use std::io::{Read, Write};
use std::time::{SystemTime, UNIX_EPOCH};

use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::error::FlightSqlError;

type HmacSha256 = Hmac<Sha256>;

pub const MAX_INLINE_SQL_BYTES: usize = 512 * 1024;
/// Wire format v4 (R3-P1-01): carries 128-bit `Option<[u8; 16]>` `bind_id`.
/// Bumped from `FSQ3` so rolling upgrades fail closed cleanly instead of mis-decoding old layout.
const MAGIC_V4: &[u8; 4] = b"FSQ4";

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[repr(u8)]
pub enum HandleKind {
    Statement = 1,
    Prepared = 2,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SignedHandlePayload {
    pub id: [u8; 16],
    pub kind: HandleKind,
    /// Optional gzip-compressed SQL for stateless cross-pod fallback (<= 64KB raw SQL).
    pub sql_gz: Option<Vec<u8>>,
    /// Optional spool key (for unpreparable read-only queries spooled on this pod).
    pub spool_key: Option<Vec<u8>>,
    /// Optional transaction ID (if bound to a transaction on this pod).
    pub txn_id: Option<Vec<u8>>,
    /// True if the prepared statement declares bind parameters (`?` / `$1`), so cross-pod
    /// stateless fallback returns retryable `UNAVAILABLE` instead of executing with 0 params.
    pub has_params: bool,
    /// Globally unique 128-bit binding ID generated on every `DoPutPreparedStatementQuery`
    /// so forked cross-pod rebinds from the same parent handle NEVER collide (closes P1-08).
    pub bind_id: Option<[u8; 16]>,
    pub sub: String,
    pub role: String,
    pub exp: u64,
}

impl SignedHandlePayload {
    pub fn decode_sql(&self) -> Result<Option<String>, FlightSqlError> {
        let Some(ref gz) = self.sql_gz else {
            return Ok(None);
        };
        // P2-13: Bound decompressed output to prevent gzip-bomb OOM
        let decoder = GzDecoder::new(gz.as_slice());
        let mut limited = decoder.take((MAX_INLINE_SQL_BYTES + 1) as u64);
        let mut buf = Vec::new();
        limited
            .read_to_end(&mut buf)
            .map_err(|e| FlightSqlError::TicketInvalid(format!("Decompress SQL failed: {e}")))?;
        if buf.len() > MAX_INLINE_SQL_BYTES {
            return Err(FlightSqlError::TicketInvalid(format!(
                "Decompressed SQL exceeds maximum size ({MAX_INLINE_SQL_BYTES} bytes)"
            )));
        }
        let sql = String::from_utf8(buf)
            .map_err(|e| FlightSqlError::TicketInvalid(format!("Invalid UTF-8 in SQL: {e}")))?;
        Ok(Some(sql))
    }
}

/// Dual-mode HMAC-SHA256 handle/ticket signer with zero-downtime key rotation (`SECRET_KEY_PREVIOUS`).
#[derive(Clone)]
pub struct TicketSigner {
    current_key: Vec<u8>,
    previous_key: Option<Vec<u8>>,
}

impl TicketSigner {
    pub fn new(current_key: Vec<u8>, previous_key: Option<Vec<u8>>) -> Self {
        Self {
            current_key,
            previous_key,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn sign_handle(
        &self,
        id: [u8; 16],
        kind: HandleKind,
        sql: Option<&str>,
        spool_key: Option<Vec<u8>>,
        txn_id: Option<Vec<u8>>,
        has_params: bool,
        bind_id: Option<[u8; 16]>,
        sub: &str,
        role: &str,
        ttl_secs: u64,
    ) -> Result<Vec<u8>, FlightSqlError> {
        let sql_gz = match sql {
            Some(s) if s.len() > MAX_INLINE_SQL_BYTES => {
                // P1-11: Fail fast instead of issuing an unconsumable handle without SQL payload
                return Err(FlightSqlError::InvalidArgument(format!(
                    "SQL statement length ({} bytes) exceeds maximum handle inline limit ({MAX_INLINE_SQL_BYTES} bytes)",
                    s.len()
                )));
            }
            Some(s) => {
                let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
                enc.write_all(s.as_bytes()).map_err(|e| {
                    FlightSqlError::Internal(format!("Compress SQL for ticket failed: {e}"))
                })?;
                Some(enc.finish().map_err(|e| {
                    FlightSqlError::Internal(format!("Finish gzip for ticket failed: {e}"))
                })?)
            }
            None => None,
        };

        let payload = SignedHandlePayload {
            id,
            kind,
            sql_gz,
            spool_key,
            txn_id,
            has_params,
            bind_id,
            sub: sub.to_string(),
            role: role.to_string(),
            exp: now_secs().saturating_add(ttl_secs.max(1)),
        };

        let payload_bytes = bincode::serialize(&payload)
            .map_err(|e| FlightSqlError::Internal(format!("Serialize handle failed: {e}")))?;
        let sig = hmac_sign(&payload_bytes, &self.current_key);

        let mut out = Vec::with_capacity(4 + 4 + payload_bytes.len() + 32);
        out.extend_from_slice(MAGIC_V4);
        out.extend_from_slice(&(payload_bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&payload_bytes);
        out.extend_from_slice(&sig);
        Ok(out)
    }

    pub fn verify_handle(&self, bytes: &[u8]) -> Result<SignedHandlePayload, FlightSqlError> {
        if bytes.len() < 4 + 4 + 32 {
            return Err(FlightSqlError::TicketInvalid(
                "Malformed or unsigned handle".to_string(),
            ));
        }
        if &bytes[..4] != MAGIC_V4 {
            if &bytes[..4] == b"FSQ3" {
                return Err(FlightSqlError::TicketInvalid(
                    "Handle uses legacy FSQ3 wire layout (server requires FSQ4); please re-prepare statement"
                        .to_string(),
                ));
            }
            return Err(FlightSqlError::TicketInvalid(
                "Malformed or unsigned handle".to_string(),
            ));
        }

        let payload_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        if bytes.len() != 8 + payload_len + 32 {
            return Err(FlightSqlError::TicketInvalid(
                "Handle length mismatch".to_string(),
            ));
        }

        let payload_bytes = &bytes[8..8 + payload_len];
        let sig = &bytes[8 + payload_len..];

        let valid_current = hmac_verify(payload_bytes, sig, &self.current_key);
        let valid_prev = if !valid_current {
            self.previous_key
                .as_ref()
                .map(|k| hmac_verify(payload_bytes, sig, k))
                .unwrap_or(false)
        } else {
            false
        };

        if !valid_current && !valid_prev {
            return Err(FlightSqlError::TicketInvalid(
                "Invalid handle HMAC signature".to_string(),
            ));
        }

        let payload: SignedHandlePayload = bincode::deserialize(payload_bytes)
            .map_err(|e| FlightSqlError::TicketInvalid(format!("Deserialize handle: {e}")))?;

        if now_secs() > payload.exp {
            return Err(FlightSqlError::TicketExpired);
        }

        Ok(payload)
    }
}

fn hmac_sign(data: &[u8], key: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hmac_verify(data: &[u8], sig: &[u8], key: &[u8]) -> bool {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.verify_slice(sig).is_ok()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sign_verify_and_rotation() {
        let key1 = b"key-one-32-bytes-long-xxxxxxxxxx".to_vec();
        let key2 = b"key-two-32-bytes-long-yyyyyyyyyy".to_vec();

        let s1 = TicketSigner::new(key1.clone(), None);
        let id = *uuid::Uuid::new_v4().as_bytes();
        let bid = *uuid::Uuid::new_v4().as_bytes();
        let raw = s1
            .sign_handle(
                id,
                HandleKind::Prepared,
                Some("SELECT '四川' WHERE ? = 1"),
                None,
                None,
                true,
                Some(bid),
                "root",
                "admin",
                60,
            )
            .unwrap();

        let s2 = TicketSigner::new(key2, Some(key1));
        assert_eq!(&raw[..4], b"FSQ4");
        let p = s2.verify_handle(&raw).unwrap();
        assert_eq!(p.id, id);
        // Legacy FSQ3 handle rejected cleanly with upgrade hint (R3-P1-01)
        let mut legacy = raw.clone();
        legacy[..4].copy_from_slice(b"FSQ3");
        let legacy_err = s2.verify_handle(&legacy).unwrap_err().to_string();
        assert!(legacy_err.contains("FSQ3") && legacy_err.contains("FSQ4"));
        assert_eq!(
            p.decode_sql().unwrap().as_deref(),
            Some("SELECT '四川' WHERE ? = 1")
        );
        assert!(p.has_params);
        assert_eq!(p.bind_id, Some(bid));
        assert_eq!(p.role, "admin");

        // Oversized SQL rejected up front (P1-11)
        let huge = "A".repeat(MAX_INLINE_SQL_BYTES + 1);
        assert!(s1
            .sign_handle(
                id,
                HandleKind::Statement,
                Some(&huge),
                None,
                None,
                false,
                None,
                "root",
                "admin",
                60
            )
            .is_err());

        // Tampering rejected
        let mut bad = raw.clone();
        bad[10] ^= 0xFF;
        assert!(s2.verify_handle(&bad).is_err());
    }
}
