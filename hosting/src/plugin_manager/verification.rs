use chrono::Utc;
use ring::signature;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

use crate::plugin_manager::manager::TrustLedger;
use crate::plugin_manager::{
    PluginError, PluginIndex, PluginTrustStore, RootStatus, TrustRoot, VerifiedPluginIndex,
};

impl PluginTrustStore {
    pub fn new(roots: Vec<TrustRoot>) -> Self {
        Self {
            roots,
            ledger: TrustLedger::default(),
            ledger_path: None,
        }
    }

    pub fn with_sequence_ledger(
        roots: Vec<TrustRoot>,
        path: impl Into<PathBuf>,
    ) -> Result<Self, PluginError> {
        let path = path.into();
        let ledger = if path.exists() {
            let mut ledger = TrustLedger::load(&path)?;
            ledger.persist(&path)?;
            ledger
        } else {
            TrustLedger::default()
        };
        Ok(Self {
            roots,
            ledger,
            ledger_path: Some(path),
        })
    }

    pub fn with_sequence_ledger_and_known_revocations(
        roots: Vec<TrustRoot>,
        path: impl Into<PathBuf>,
        known_ledger_paths: impl IntoIterator<Item = PathBuf>,
    ) -> Result<Self, PluginError> {
        let mut trust = Self::with_sequence_ledger(roots, path)?;
        for known_path in known_ledger_paths {
            if known_path.exists() {
                let known = TrustLedger::load(&known_path)?;
                trust.ledger.revoked_roots.extend(known.revoked_roots);
            }
        }
        Ok(trust)
    }

    /// Verifies exact index bytes and advances the registry trust ledger on success.
    ///
    /// The method authenticates bytes before parsing, then checks signer status, index identity,
    /// expiry, and sequence. Distributed root revocations and the accepted sequence are persisted
    /// before the returned value can be used to plan an installation.
    ///
    /// # Errors
    ///
    /// Returns a typed error for invalid signatures, revoked or expired roots, registry mismatch,
    /// stale indexes, sequence rollback, malformed data, or ledger I/O failures.
    ///
    /// # Panics
    ///
    /// This method does not panic for malformed index or signature input.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use crate::plugin_manager::{PluginError, PluginTrustStore, VerifiedPluginIndex};
    ///
    /// fn authenticate(
    ///     trust: &mut PluginTrustStore,
    ///     bytes: &[u8],
    ///     signature: &[u8],
    /// ) -> Result<VerifiedPluginIndex, PluginError> {
    ///     trust.verify_index("stable", bytes, signature)
    /// }
    /// ```
    pub fn verify_index(
        &mut self,
        registry_id: &str,
        bytes: &[u8],
        signature_bytes: &[u8],
    ) -> Result<VerifiedPluginIndex, PluginError> {
        self.verify_index_at(registry_id, bytes, signature_bytes, Utc::now(), false)
    }

    /// Verifies cached, previously accepted metadata using the time it was prepared.
    ///
    /// This method still validates the exact Ed25519 signature, registry, sequence, and all
    /// revocations known to this trust store. It checks root and index expiry at `accepted_at`
    /// so an offline bundle can reuse metadata that was valid when it was prepared.
    pub fn verify_index_for_offline_reuse(
        &mut self,
        registry_id: &str,
        bytes: &[u8],
        signature_bytes: &[u8],
        accepted_at: chrono::DateTime<Utc>,
    ) -> Result<VerifiedPluginIndex, PluginError> {
        self.verify_index_at(registry_id, bytes, signature_bytes, accepted_at, true)
    }

    fn verify_index_at(
        &mut self,
        registry_id: &str,
        bytes: &[u8],
        signature_bytes: &[u8],
        verified_at: chrono::DateTime<Utc>,
        offline_reuse: bool,
    ) -> Result<VerifiedPluginIndex, PluginError> {
        let mut signed_by = None;
        let mut matched_revoked_root = false;
        let mut matched_expired_root = false;
        for root in &self.roots {
            let signature_is_valid =
                signature::UnparsedPublicKey::new(&signature::ED25519, &root.public_key)
                    .verify(bytes, signature_bytes)
                    .is_ok();
            if !signature_is_valid {
                continue;
            }
            if root.status == RootStatus::Revoked || self.ledger.revoked_roots.contains(&root.id) {
                matched_revoked_root = true;
                continue;
            }
            if root
                .not_after
                .is_some_and(|not_after| not_after <= verified_at)
            {
                matched_expired_root = true;
                continue;
            }
            signed_by = Some(root.id.as_str());
            break;
        }
        let Some(signed_by) = signed_by else {
            return Err(if matched_revoked_root {
                PluginError::RootRevoked
            } else if matched_expired_root {
                PluginError::RootExpired
            } else {
                PluginError::Signature
            });
        };

        let index: PluginIndex = serde_json::from_slice(bytes)?;
        index.validate()?;
        if index.registry != registry_id {
            return Err(PluginError::RegistryMismatch);
        }
        if index.expires_at <= verified_at {
            return Err(PluginError::Expired);
        }
        if index.revoked_roots.iter().any(|root| root == signed_by) {
            return Err(PluginError::Invalid(
                "an index cannot revoke its own signing root".into(),
            ));
        }
        for next_root_id in &index.next_roots {
            if next_root_id == signed_by {
                return Err(PluginError::Invalid(
                    "an index cannot nominate its own signing root as next".into(),
                ));
            }
            let next_root = self
                .roots
                .iter()
                .find(|root| &root.id == next_root_id)
                .ok_or_else(|| {
                    PluginError::Invalid(
                        "index nominates a root absent from the trusted bundle".into(),
                    )
                })?;
            if next_root.status == RootStatus::Revoked
                || self.ledger.revoked_roots.contains(next_root_id)
            {
                return Err(PluginError::RootRevoked);
            }
            if next_root
                .not_after
                .is_some_and(|not_after| not_after <= verified_at)
            {
                return Err(PluginError::RootExpired);
            }
        }
        let accepted = self.ledger.sequences.get(registry_id).copied().unwrap_or(0);
        if !offline_reuse && index.sequence < accepted {
            return Err(PluginError::Rollback {
                received: index.sequence,
                accepted,
            });
        }
        let signed_bytes_digest = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
        if index.sequence == accepted
            && self
                .ledger
                .sequence_digests
                .get(registry_id)
                .is_none_or(|accepted_digest| accepted_digest != &signed_bytes_digest)
        {
            return Err(PluginError::SequenceConflict {
                sequence: index.sequence,
            });
        }

        let mut next = self.ledger.clone();
        if index.sequence >= accepted {
            next.sequences
                .insert(registry_id.to_owned(), index.sequence);
            next.sequence_digests
                .insert(registry_id.to_owned(), signed_bytes_digest.clone());
        }
        next.revoked_roots
            .extend(index.revoked_roots.iter().cloned());
        if !offline_reuse && let Some(path) = self.ledger_path.as_ref() {
            next.persist(path)?;
        }
        self.ledger = next;
        Ok(VerifiedPluginIndex::from_trusted_verification(
            index,
            registry_id,
            signed_by,
            signed_bytes_digest,
            signature_bytes.to_vec(),
        ))
    }

    pub fn accepted_sequence(&self, registry_id: &str) -> Option<u64> {
        self.ledger.sequences.get(registry_id).copied()
    }

    pub fn restore_accepted_sequence(
        &mut self,
        registry_id: impl Into<String>,
        sequence: u64,
    ) -> Result<(), PluginError> {
        let registry_id = registry_id.into();
        let mut next = self.ledger.clone();
        let entry = next.sequences.entry(registry_id.clone()).or_default();
        if sequence > *entry {
            *entry = sequence;
            next.sequence_digests.remove(&registry_id);
        }
        if let Some(path) = self.ledger_path.as_ref() {
            next.persist(path)?;
        }
        self.ledger = next;
        Ok(())
    }
}
