use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

/// A stateless ticket handle: encodes query metadata with HMAC-SHA256 signature.
/// Format: `<payload_base64>.<signature_base64>`
/// Payload is bincode-serialized TicketPayload.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct TicketPayload {
    /// SQL query or statement handle
    pub handle: String,
    /// Transaction ID (if transactional)
    pub txn_id: Option<Vec<u8>>,
    /// Creation timestamp (epoch seconds)
    pub created_at: u64,
    /// Expiry timestamp (epoch seconds)
    pub expires_at: u64,
}

const TICKET_TTL_SECS: u64 = 3600; // 1 hour

/// Create a signed stateless ticket.
pub fn create_ticket(
    handle: &str,
    txn_id: Option<Vec<u8>>,
    hmac_key: &[u8],
) -> Result<Vec<u8>, String> {
    let now = now_secs();
    let payload = TicketPayload {
        handle: handle.to_string(),
        txn_id,
        created_at: now,
        expires_at: now + TICKET_TTL_SECS,
    };

    let payload_bytes = bincode::serialize(&payload)
        .map_err(|e| format!("Ticket serialize: {e}"))?;

    let signature = sign(&payload_bytes, hmac_key);

    // Format: length(4 bytes) + payload + signature(32 bytes)
    let mut ticket = Vec::with_capacity(4 + payload_bytes.len() + 32);
    ticket.extend_from_slice(&(payload_bytes.len() as u32).to_le_bytes());
    ticket.extend_from_slice(&payload_bytes);
    ticket.extend_from_slice(&signature);

    Ok(ticket)
}

/// Verify and decode a stateless ticket.
pub fn verify_ticket(
    ticket: &[u8],
    hmac_key: &[u8],
) -> Result<TicketPayload, String> {
    if ticket.len() < 4 + 32 {
        return Err("Ticket too short".to_string());
    }

    let payload_len = u32::from_le_bytes(ticket[..4].try_into().unwrap()) as usize;
    if ticket.len() != 4 + payload_len + 32 {
        return Err("Ticket length mismatch".to_string());
    }

    let payload_bytes = &ticket[4..4 + payload_len];
    let signature = &ticket[4 + payload_len..];

    // Verify signature
    if !verify_sig(payload_bytes, signature, hmac_key) {
        return Err("Invalid ticket signature".to_string());
    }

    let payload: TicketPayload = bincode::deserialize(payload_bytes)
        .map_err(|e| format!("Ticket deserialize: {e}"))?;

    // Check expiry
    let now = now_secs();
    if now > payload.expires_at {
        return Err("Ticket expired".to_string());
    }

    Ok(payload)
}

fn sign(data: &[u8], key: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key)
        .expect("HMAC key length is always valid");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn verify_sig(data: &[u8], signature: &[u8], key: &[u8]) -> bool {
    let mut mac = HmacSha256::new_from_slice(key)
        .expect("HMAC key length is always valid");
    mac.update(data);
    mac.verify_slice(signature).is_ok()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_KEY: &[u8] = b"test-hmac-key-32-bytes-long-xxxx";

    #[test]
    fn test_create_and_verify_ticket() {
        let ticket = create_ticket("SELECT 1", None, TEST_KEY).unwrap();
        let payload = verify_ticket(&ticket, TEST_KEY).unwrap();
        assert_eq!(payload.handle, "SELECT 1");
        assert!(payload.txn_id.is_none());
    }

    #[test]
    fn test_ticket_with_txn_id() {
        let txn_id = b"txn-123".to_vec();
        let ticket = create_ticket("INSERT INTO t", Some(txn_id.clone()), TEST_KEY).unwrap();
        let payload = verify_ticket(&ticket, TEST_KEY).unwrap();
        assert_eq!(payload.handle, "INSERT INTO t");
        assert_eq!(payload.txn_id.unwrap(), txn_id);
    }

    #[test]
    fn test_ticket_wrong_key_fails() {
        let ticket = create_ticket("SELECT 1", None, TEST_KEY).unwrap();
        let result = verify_ticket(&ticket, b"wrong-key-that-is-also-long-xxxx");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("signature"));
    }

    #[test]
    fn test_ticket_tampered_fails() {
        let mut ticket = create_ticket("SELECT 1", None, TEST_KEY).unwrap();
        // Flip a byte in the payload area
        if ticket.len() > 10 {
            ticket[10] ^= 0xFF;
        }
        let result = verify_ticket(&ticket, TEST_KEY);
        assert!(result.is_err());
    }

    #[test]
    fn test_ticket_too_short() {
        let result = verify_ticket(&[0; 10], TEST_KEY);
        assert!(result.is_err());
    }

    #[test]
    fn test_ticket_expiry() {
        let now = now_secs();
        let payload = TicketPayload {
            handle: "test".to_string(),
            txn_id: None,
            created_at: now - 7200, // 2 hours ago
            expires_at: now - 3600, // expired 1 hour ago
        };
        let payload_bytes = bincode::serialize(&payload).unwrap();
        let signature = sign(&payload_bytes, TEST_KEY);

        let mut ticket = Vec::new();
        ticket.extend_from_slice(&(payload_bytes.len() as u32).to_le_bytes());
        ticket.extend_from_slice(&payload_bytes);
        ticket.extend_from_slice(&signature);

        let result = verify_ticket(&ticket, TEST_KEY);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("expired"));
    }

    // ---- Security: HMAC ticket attack vectors (10+) ----

    // 1. Truncated ticket (missing signature bytes)
    #[test]
    fn test_ticket_truncated_signature() {
        let ticket = create_ticket("SELECT 1", None, TEST_KEY).unwrap();
        // Remove last 10 bytes from signature
        let truncated = &ticket[..ticket.len() - 10];
        assert!(verify_ticket(truncated, TEST_KEY).is_err());
    }

    // 2. Extended ticket (extra bytes appended)
    #[test]
    fn test_ticket_extra_bytes() {
        let mut ticket = create_ticket("SELECT 1", None, TEST_KEY).unwrap();
        ticket.extend_from_slice(b"extra-garbage");
        assert!(verify_ticket(&ticket, TEST_KEY).is_err());
    }

    // 3. All-zeros ticket
    #[test]
    fn test_ticket_all_zeros() {
        let zeros = vec![0u8; 100];
        assert!(verify_ticket(&zeros, TEST_KEY).is_err());
    }

    // 4. Signature from different payload
    #[test]
    fn test_ticket_signature_swap() {
        let ticket1 = create_ticket("SELECT 1", None, TEST_KEY).unwrap();
        let ticket2 = create_ticket("DROP TABLE users", None, TEST_KEY).unwrap();

        // Take payload from ticket1, signature from ticket2
        let payload_len1 = u32::from_le_bytes(ticket1[..4].try_into().unwrap()) as usize;
        let payload_len2 = u32::from_le_bytes(ticket2[..4].try_into().unwrap()) as usize;

        let mut forged = Vec::new();
        forged.extend_from_slice(&ticket1[..4 + payload_len1]); // header + payload from ticket1
        forged.extend_from_slice(&ticket2[4 + payload_len2..]); // signature from ticket2

        assert!(verify_ticket(&forged, TEST_KEY).is_err());
    }

    // 5. Empty key
    #[test]
    fn test_ticket_empty_key_create_and_verify() {
        let key = b"";
        let ticket = create_ticket("SELECT 1", None, key).unwrap();
        let payload = verify_ticket(&ticket, key).unwrap();
        assert_eq!(payload.handle, "SELECT 1");
    }

    // 6. Different key cannot verify
    #[test]
    fn test_ticket_cross_key_verification() {
        let key_a = b"key-a-32-bytes-xxxxxxxxxxxx-pad";
        let key_b = b"key-b-32-bytes-xxxxxxxxxxxx-pad";
        let ticket = create_ticket("SELECT 1", None, key_a).unwrap();
        assert!(verify_ticket(&ticket, key_b).is_err());
    }

    // 7. Payload length field overflow
    #[test]
    fn test_ticket_payload_length_overflow() {
        let mut ticket = vec![0u8; 40];
        // Set payload_len to a huge value
        let huge_len: u32 = 0xFFFFFFFF;
        ticket[..4].copy_from_slice(&huge_len.to_le_bytes());
        assert!(verify_ticket(&ticket, TEST_KEY).is_err());
    }

    // 8. Payload length field = 0
    #[test]
    fn test_ticket_zero_payload_length() {
        let mut ticket = vec![0u8; 4 + 0 + 32]; // header + 0 payload + 32 sig
        ticket[..4].copy_from_slice(&0u32.to_le_bytes());
        assert!(verify_ticket(&ticket, TEST_KEY).is_err());
    }

    // 9. Very large handle string
    #[test]
    fn test_ticket_large_handle() {
        let large_handle = "X".repeat(100_000);
        let ticket = create_ticket(&large_handle, None, TEST_KEY).unwrap();
        let payload = verify_ticket(&ticket, TEST_KEY).unwrap();
        assert_eq!(payload.handle.len(), 100_000);
    }

    // 10. Binary txn_id
    #[test]
    fn test_ticket_binary_txn_id() {
        let txn_id = (0..256).map(|i| i as u8).collect::<Vec<u8>>();
        let ticket = create_ticket("query", Some(txn_id.clone()), TEST_KEY).unwrap();
        let payload = verify_ticket(&ticket, TEST_KEY).unwrap();
        assert_eq!(payload.txn_id.unwrap(), txn_id);
    }

    // 11. Bit flip in every position of signature
    #[test]
    fn test_ticket_single_bit_flip_signature() {
        let ticket = create_ticket("SELECT 1", None, TEST_KEY).unwrap();
        let payload_len = u32::from_le_bytes(ticket[..4].try_into().unwrap()) as usize;
        let sig_start = 4 + payload_len;

        for byte_offset in 0..32 {
            for bit in 0..8 {
                let mut tampered = ticket.clone();
                tampered[sig_start + byte_offset] ^= 1 << bit;
                assert!(
                    verify_ticket(&tampered, TEST_KEY).is_err(),
                    "Bit flip at sig byte {byte_offset} bit {bit} was not detected"
                );
            }
        }
    }

    // 12. Bit flip in payload
    #[test]
    fn test_ticket_single_bit_flip_payload() {
        let ticket = create_ticket("SELECT 1", None, TEST_KEY).unwrap();
        let payload_len = u32::from_le_bytes(ticket[..4].try_into().unwrap()) as usize;

        for byte_offset in 0..payload_len {
            let mut tampered = ticket.clone();
            tampered[4 + byte_offset] ^= 0x01;
            assert!(
                verify_ticket(&tampered, TEST_KEY).is_err(),
                "Bit flip at payload byte {byte_offset} was not detected"
            );
        }
    }
}
