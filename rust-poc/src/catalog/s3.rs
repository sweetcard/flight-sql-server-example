use crate::error::FlightSqlError;

/// S3 client wrapper for catalog operations.
/// Uses aws-sdk-s3 for actual S3 access. Provides head/get/put with ETag support.
pub struct S3Client {
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
}

/// Result of a HEAD request.
pub struct HeadResult {
    pub etag: Option<String>,
    pub exists: bool,
}

impl S3Client {
    /// Create a new S3 client from environment config.
    /// Reads AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION.
    /// Enables path-style access for MinIO/S3-compatible storage.
    pub async fn from_env(bucket: &str, key: &str) -> Result<Self, FlightSqlError> {
        let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        // Use path-style access for compatibility with MinIO and S3-compatible storage
        let s3_config = aws_sdk_s3::config::Builder::from(&config)
            .force_path_style(true)
            .build();
        let client = aws_sdk_s3::Client::from_conf(s3_config);
        Ok(Self {
            client,
            bucket: bucket.to_string(),
            key: key.to_string(),
        })
    }

    /// HEAD: check if the catalog object exists and get its ETag.
    pub async fn head_object(&self) -> Result<HeadResult, FlightSqlError> {
        match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(&self.key)
            .send()
            .await
        {
            Ok(resp) => Ok(HeadResult {
                etag: resp.e_tag().map(|s| s.to_string()),
                exists: true,
            }),
            Err(err) => {
                let service_err = err.into_service_error();
                if service_err.is_not_found() {
                    Ok(HeadResult {
                        etag: None,
                        exists: false,
                    })
                } else {
                    Err(FlightSqlError::S3(format!(
                        "HEAD {}/{} failed: {}",
                        self.bucket, self.key, service_err
                    )))
                }
            }
        }
    }

    /// GET: download the catalog JSON.
    pub async fn get_object(&self) -> Result<(String, Option<String>), FlightSqlError> {
        let resp = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(&self.key)
            .send()
            .await
            .map_err(|e| FlightSqlError::S3(format!("GET failed: {e}")))?;

        let etag = resp.e_tag().map(|s| s.to_string());
        let body = resp
            .body
            .collect()
            .await
            .map_err(|e| FlightSqlError::S3(format!("Body read failed: {e}")))?;
        let text = String::from_utf8(body.into_bytes().to_vec())
            .map_err(|e| FlightSqlError::S3(format!("Invalid UTF-8: {e}")))?;

        Ok((text, etag))
    }

    /// PUT: upload catalog JSON with conditional write (If-Match ETag for CAS).
    /// Returns the new ETag on success.
    pub async fn put_object(
        &self,
        body: &str,
        expected_etag: Option<&str>,
    ) -> Result<String, FlightSqlError> {
        let mut req = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(&self.key)
            .content_type("application/json")
            .body(aws_sdk_s3::primitives::ByteStream::from(
                body.as_bytes().to_vec(),
            ));

        // Conditional write for CAS:
        // - If we have an ETag: only succeed if current object matches (update)
        // - If no ETag: only succeed if the object doesn't exist yet (create)
        if let Some(etag) = expected_etag {
            req = req.set_if_match(Some(etag.to_string()));
        } else {
            req = req.set_if_none_match(Some("*".to_string()));
        }

        let resp = req
            .send()
            .await
            .map_err(|e| {
                let svc_err = e.into_service_error();
                let msg = format!("{svc_err}");
                let debug_msg = format!("{svc_err:?}");
                // Check for precondition failed (CAS conflict)
                if msg.contains("PreconditionFailed") || msg.contains("412") {
                    FlightSqlError::CatalogConflict { retries: 0 }
                } else {
                    FlightSqlError::S3(format!("PUT {}/{} failed: {} (debug: {})",
                        self.bucket, self.key, msg, debug_msg))
                }
            })?;

        Ok(resp.e_tag().unwrap_or_default().to_string())
    }
}

/// CAS (Compare-And-Swap) write with exponential backoff.
/// Retries up to `max_retries` times on conflict.
pub async fn cas_write(
    s3: &S3Client,
    body: &str,
    expected_etag: Option<&str>,
    max_retries: u32,
) -> Result<String, FlightSqlError> {
    let mut etag = expected_etag.map(|s| s.to_string());
    let mut attempt = 0;

    loop {
        match s3
            .put_object(body, etag.as_deref())
            .await
        {
            Ok(new_etag) => return Ok(new_etag),
            Err(FlightSqlError::CatalogConflict { .. }) if attempt < max_retries => {
                attempt += 1;
                let delay = std::time::Duration::from_millis(100 * 2u64.pow(attempt));
                tracing::warn!(
                    "CAS conflict (attempt {}/{}), retrying in {:?}",
                    attempt,
                    max_retries,
                    delay
                );
                tokio::time::sleep(delay).await;

                // Re-read the current etag
                let head = s3.head_object().await?;
                etag = head.etag;
            }
            Err(e) => {
                return Err(match e {
                    FlightSqlError::CatalogConflict { .. } => {
                        FlightSqlError::CatalogConflict { retries: max_retries }
                    }
                    other => other,
                });
            }
        }
    }
}
