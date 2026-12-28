//! Transport-neutral request signing shared by first-party providers.

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// Signature fields used by an AWS Signature Version 4 request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AwsSigV4Signature {
    /// `Authorization` header value for the signed request.
    pub authorization: String,
    /// UTC timestamp included in the signed request.
    pub amz_date: String,
    /// Lowercase hexadecimal SHA-256 digest of the request payload.
    pub payload_hash: String,
}

/// Signs an AWS Signature Version 4 request using the caller's timestamp and canonical URL parts.
///
/// `amz_date` must use `YYYYMMDDTHHMMSSZ`; `canonical_query` must already use AWS canonical
/// percent encoding and sorting. Secret material is used only for the returned signature.
#[expect(
    clippy::too_many_arguments,
    reason = "Keep SigV4 signing inputs explicit and aligned with the canonical request fields."
)]
pub fn sign_aws_sigv4(
    method: &str,
    host: &str,
    canonical_uri: &str,
    canonical_query: &str,
    region: &str,
    service: &str,
    access_key_id: &str,
    secret_access_key: &str,
    payload: &[u8],
    amz_date: &str,
) -> Result<AwsSigV4Signature, &'static str> {
    if method.is_empty()
        || host.is_empty()
        || region.is_empty()
        || service.is_empty()
        || access_key_id.is_empty()
        || secret_access_key.is_empty()
        || amz_date.len() != 16
    {
        return Err("AWS Signature Version 4 inputs are invalid");
    }
    let date_stamp = &amz_date[..8];
    let payload_hash = hex::encode(Sha256::digest(payload));
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_headers =
        format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let credential_scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );
    let signing_key = aws_sigv4_signing_key(secret_access_key, date_stamp, region, service)?;
    let signature = hmac_hex(&signing_key, string_to_sign.as_bytes())?;
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );
    Ok(AwsSigV4Signature {
        authorization,
        amz_date: amz_date.to_owned(),
        payload_hash,
    })
}

/// Returns an HMAC-SHA256 signature in lowercase hexadecimal form.
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> Result<String, &'static str> {
    hmac_hex(key, message)
}

fn aws_sigv4_signing_key(
    secret: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
) -> Result<Vec<u8>, &'static str> {
    let date_key = hmac_bytes(format!("AWS4{secret}").as_bytes(), date_stamp.as_bytes())?;
    let region_key = hmac_bytes(&date_key, region.as_bytes())?;
    let service_key = hmac_bytes(&region_key, service.as_bytes())?;
    hmac_bytes(&service_key, b"aws4_request")
}

fn hmac_hex(key: &[u8], message: &[u8]) -> Result<String, &'static str> {
    hmac_bytes(key, message).map(hex::encode)
}

fn hmac_bytes(key: &[u8], message: &[u8]) -> Result<Vec<u8>, &'static str> {
    let mut mac = HmacSha256::new_from_slice(key).map_err(|_| "HMAC key is invalid")?;
    mac.update(message);
    Ok(mac.finalize().into_bytes().to_vec())
}

#[cfg(test)]
mod tests {
    use super::{hmac_sha256_hex, sign_aws_sigv4};

    #[test]
    fn hmac_sha256_matches_the_published_known_answer() {
        let signature =
            hmac_sha256_hex(b"key", b"The quick brown fox jumps over the lazy dog").expect("HMAC");

        assert_eq!(
            signature,
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
    }

    #[test]
    fn sigv4_signing_is_deterministic_and_hashes_the_payload() {
        let signature = sign_aws_sigv4(
            "GET",
            "example.amazonaws.com",
            "/",
            "",
            "us-east-1",
            "service",
            "AKIDEXAMPLE",
            "secret",
            b"",
            "20150830T123600Z",
        )
        .expect("SigV4");
        let repeated = sign_aws_sigv4(
            "GET",
            "example.amazonaws.com",
            "/",
            "",
            "us-east-1",
            "service",
            "AKIDEXAMPLE",
            "secret",
            b"",
            "20150830T123600Z",
        )
        .expect("same SigV4 inputs");

        assert_eq!(signature, repeated);
        assert_eq!(
            signature.payload_hash,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert!(!signature.authorization.contains("secret"));
    }
}
