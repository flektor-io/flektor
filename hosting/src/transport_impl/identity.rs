use crate::contracts::ports::{
    IDENTITY_ALGORITHM, IdentityClaims, IdentityError, RequestIdentitySigner,
};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as EngineGeneralPurposeURLSAFENOPAD;
use ring::signature::Ed25519KeyPair;
use serde::Serialize;
use std::fs::read as FsRead;
use std::path::Path;
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;

#[derive(Clone)]
pub struct FileIdentitySigner {
    key_id: String,
    issuer: String,
    key: Arc<Ed25519KeyPair>,
}

impl FileIdentitySigner {
    pub fn from_file(
        path: impl AsRef<Path>,
        key_id: impl Into<String>,
        issuer: impl Into<String>,
    ) -> Result<Self, IdentityError> {
        let private_key = FsRead(path).map_err(|_| IdentityError::KeyMaterial)?;
        let private_key = decode_private_key_material(&private_key)?;
        // Node's crypto module exports Ed25519 PKCS#8 private keys as v1 (without
        // the public-key field), while ring's strict parser only accepts v2. The
        // unchecked parser accepts both forms and derives the public key from the
        // private seed when v1 is supplied.
        let key = Ed25519KeyPair::from_pkcs8_maybe_unchecked(&private_key)
            .map_err(|_| IdentityError::KeyMaterial)?;
        let key_id = key_id.into();
        let issuer = issuer.into();
        if key_id.trim().is_empty() || issuer.trim().is_empty() {
            return Err(IdentityError::KeyMaterial);
        }
        Ok(Self {
            key_id,
            issuer,
            key: Arc::new(key),
        })
    }
}

fn decode_private_key_material(private_key: &[u8]) -> Result<Vec<u8>, IdentityError> {
    const PEM_BEGIN: &str = "-----BEGIN PRIVATE KEY-----";
    const PEM_END: &str = "-----END PRIVATE KEY-----";

    if !private_key.starts_with(PEM_BEGIN.as_bytes()) {
        return Ok(private_key.to_vec());
    }

    let pem = StrFromUtf8(private_key)
        .map_err(|_| IdentityError::KeyMaterial)?
        .trim();
    let body = pem
        .strip_prefix(PEM_BEGIN)
        .and_then(|value| value.strip_suffix(PEM_END))
        .ok_or(IdentityError::KeyMaterial)?;
    let encoded: String = body.split_whitespace().collect();
    EngineGeneralPurposeSTANDARD
        .decode(encoded)
        .map_err(|_| IdentityError::KeyMaterial)
}

#[async_trait]
impl RequestIdentitySigner for FileIdentitySigner {
    async fn sign(&self, mut claims: IdentityClaims) -> Result<String, IdentityError> {
        claims.iss.clone_from(&self.issuer);
        claims.kid.clone_from(&self.key_id);
        claims.validate()?;
        let header = IdentityHeader {
            alg: IDENTITY_ALGORITHM,
            kid: self.key_id.clone(),
            typ: "flektor-identity",
        };
        let encoder = EngineGeneralPurposeURLSAFENOPAD;
        let header_part =
            encoder.encode(serde_json::to_vec(&header).map_err(|_| IdentityError::KeyMaterial)?);
        let claims_part =
            encoder.encode(serde_json::to_vec(&claims).map_err(|_| IdentityError::KeyMaterial)?);
        let signing_input = format!("{header_part}.{claims_part}");
        let signature = self.key.sign(signing_input.as_bytes());
        Ok(format!(
            "{signing_input}.{}",
            encoder.encode(signature.as_ref())
        ))
    }
}

#[derive(Serialize)]
struct IdentityHeader<'a> {
    alg: &'a str,
    kid: String,
    typ: &'a str,
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{IdentityClaims, IdentityError, RequestIdentitySigner};
    use crate::transport_impl::identity::FileIdentitySigner;
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD as EngineGeneralPurposeURLSAFENOPAD;
    use ring::rand::SystemRandom;
    use ring::signature::Ed25519KeyPair;
    use std::env::temp_dir as EnvTempDir;
    use std::fs::remove_file as FsRemoveFile;
    use std::fs::write as FsWrite;
    use std::process::id as ProcessId;

    #[tokio::test]
    async fn file_signer_validates_key_material_and_emits_redacted_identity_tokens() {
        // Arrange
        let directory = EnvTempDir();
        let path = directory.join(format!("flektor-identity-{}.pk8", ProcessId()));
        let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).expect("key material");
        FsWrite(&path, key.as_ref()).expect("write key material");

        // Act
        let missing = FileIdentitySigner::from_file(
            directory.join("flektor-identity-missing.pk8"),
            "key-1",
            "issuer",
        );
        let invalid = {
            let invalid_path =
                directory.join(format!("flektor-identity-invalid-{}.pk8", ProcessId()));
            FsWrite(&invalid_path, b"invalid").expect("write invalid key");
            let result = FileIdentitySigner::from_file(&invalid_path, "key-1", "issuer");
            let _ = FsRemoveFile(invalid_path);
            result
        };
        let blank_key_id = FileIdentitySigner::from_file(&path, " ", "issuer");
        let signer = FileIdentitySigner::from_file(&path, "key-1", "issuer").expect("signer");
        let token = signer
            .sign(IdentityClaims::for_audience("audience").with_subject("subject"))
            .await;
        let invalid_claims = signer.sign(IdentityClaims::for_audience("")).await;
        let _ = FsRemoveFile(&path);

        // Assert
        assert!(matches!(missing, Err(IdentityError::KeyMaterial)));
        assert!(matches!(invalid, Err(IdentityError::KeyMaterial)));
        assert!(matches!(blank_key_id, Err(IdentityError::KeyMaterial)));
        let token = token.expect("signed token");
        assert_eq!(token.split('.').count(), 3);
        let header = EngineGeneralPurposeURLSAFENOPAD
            .decode(token.split('.').next().expect("header"))
            .expect("header encoding");
        let header = String::from_utf8(header).expect("header json");
        assert!(header.contains("Ed25519"));
        assert!(header.contains("key-1"));
        assert!(!token.contains("secret"));
        assert!(matches!(
            invalid_claims,
            Err(IdentityError::InvalidClaims(_))
        ));
    }
}
