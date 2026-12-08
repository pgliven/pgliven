use std::collections::{BTreeMap, HashMap};

use aes_gcm::{
    Aes256Gcm, Key, Nonce,
    aead::{Aead, KeyInit, Payload},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hkdf::Hkdf;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use thiserror::Error;

const TICKET_VERSION: &str = "v1";
const HKDF_INFO: &[u8] = b"pgliven-ticket-v1";
const MASTER_HKDF_SALT: &[u8] = b"pgliven-master-v1";
const MASTER_TICKET_INFO: &[u8] = b"pgliven-ticket-master-v1";
const MASTER_ADMIN_INFO: &[u8] = b"pgliven-admin-v1";
const SALT_LEN: usize = 16;
const NONCE_LEN: usize = 12;
const DEFAULT_MAX_TTL_SECS: i64 = 3600;
const DEFAULT_MAX_SESSION_AGE_SECS: i64 = 86_400;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RlsClaims {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default)]
    pub claims: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketPayload {
    pub sql: String,
    /// Exact driver-formatted text parameters (`None` = SQL NULL).
    #[serde(default)]
    pub params: Vec<Option<String>>,
    /// Composite primary key column positions or names (optional; empty falls back to full replace).
    #[serde(default)]
    pub pk: Vec<String>,
    /// Canonical SHA-256 hash computed in Node over initial SSR rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rls: Option<RlsClaims>,
    /// Opaque revocation tags (e.g. `["user:42", "org:acme"]`).
    #[serde(default)]
    pub tags: Vec<String>,
    /// Optional per-query row limit override signed by the backend (clamped to server hard ceiling).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<usize>,
    /// Issued-at Unix timestamp (seconds).
    pub iat: i64,
    /// Original issued-at timestamp carried across `renew()` calls so revoking a tag
    /// cannot be bypassed by renewing an old ticket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orig_iat: Option<i64>,
    /// Expiry Unix timestamp (seconds).
    pub exp: i64,
}

impl TicketPayload {
    /// Effective issue timestamp used for revocation checks (`min(orig_iat, iat)`).
    pub fn effective_iat(&self) -> i64 {
        match self.orig_iat {
            Some(orig) => orig.min(self.iat),
            None => self.iat,
        }
    }
}

#[derive(Debug, Error)]
pub enum TicketError {
    #[error("malformed ticket format")]
    Malformed,
    #[error("unsupported ticket version '{0}'")]
    UnsupportedVersion(String),
    #[error("unknown key id '{0}'")]
    UnknownKey(String),
    #[error("ticket decryption or authentication failed")]
    DecryptFailed,
    #[error("invalid ticket JSON payload: {0}")]
    InvalidPayload(String),
    #[error("ticket expired")]
    Expired,
    #[error("ticket issued in the future")]
    InvalidIssuedAt,
    #[error("ticket lifetime exceeds max allowed TTL ({max_secs}s)")]
    TtlExceeded { max_secs: i64 },
}

#[derive(Debug, Clone)]
pub struct TicketCodec {
    primary_kid: String,
    keys: HashMap<String, Vec<u8>>,
    max_ttl_secs: i64,
    max_session_age_secs: i64,
}

impl TicketCodec {
    pub fn new(primary_kid: String, keys: HashMap<String, Vec<u8>>) -> Self {
        Self {
            primary_kid,
            keys,
            max_ttl_secs: DEFAULT_MAX_TTL_SECS,
            max_session_age_secs: DEFAULT_MAX_SESSION_AGE_SECS,
        }
    }

    pub fn with_max_ttl(mut self, max_ttl_secs: i64) -> Self {
        self.max_ttl_secs = max_ttl_secs.max(60);
        if self.max_session_age_secs < self.max_ttl_secs {
            self.max_session_age_secs = self.max_ttl_secs;
        }
        self
    }

    pub fn with_max_session_age(mut self, max_session_age_secs: i64) -> Self {
        self.max_session_age_secs = max_session_age_secs.max(self.max_ttl_secs);
        self
    }

    pub fn max_ttl_secs(&self) -> i64 {
        self.max_ttl_secs
    }

    pub fn max_session_age_secs(&self) -> i64 {
        self.max_session_age_secs
    }

    /// Encrypts a ticket payload using HKDF-SHA256 per-ticket subkey derivation + AES-256-GCM.
    /// Format: `v1.<kid>.<salt_b64url>.<nonce_b64url>.<ciphertext_b64url>`
    pub fn encrypt(&self, payload: &TicketPayload) -> Result<String, TicketError> {
        let master = self
            .keys
            .get(&self.primary_kid)
            .ok_or_else(|| TicketError::UnknownKey(self.primary_kid.clone()))?;

        let mut salt = [0u8; SALT_LEN];
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rand::thread_rng().fill_bytes(&mut salt);
        rand::thread_rng().fill_bytes(&mut nonce_bytes);

        let subkey = derive_subkey(master, &salt)?;
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&subkey));
        let aad = format!("{TICKET_VERSION}.{}", self.primary_kid);
        let plaintext =
            serde_json::to_vec(payload).map_err(|e| TicketError::InvalidPayload(e.to_string()))?;

        let ciphertext = cipher
            .encrypt(
                Nonce::from_slice(&nonce_bytes),
                Payload {
                    msg: &plaintext,
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| TicketError::DecryptFailed)?;

        Ok(format!(
            "{TICKET_VERSION}.{}.{}.{}.{}",
            self.primary_kid,
            URL_SAFE_NO_PAD.encode(salt),
            URL_SAFE_NO_PAD.encode(nonce_bytes),
            URL_SAFE_NO_PAD.encode(ciphertext)
        ))
    }

    /// Decrypts and authenticates a ticket without checking expiry (for `pgliven explain --allow-expired`).
    pub fn decrypt_allow_expired(&self, token: &str) -> Result<TicketPayload, TicketError> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 5 {
            return Err(TicketError::Malformed);
        }
        let [ver, kid, salt_b64, nonce_b64, ct_b64] =
            [parts[0], parts[1], parts[2], parts[3], parts[4]];
        if ver != TICKET_VERSION {
            return Err(TicketError::UnsupportedVersion(ver.to_string()));
        }
        let master = self
            .keys
            .get(kid)
            .ok_or_else(|| TicketError::UnknownKey(kid.to_string()))?;

        let salt = URL_SAFE_NO_PAD
            .decode(salt_b64)
            .map_err(|_| TicketError::Malformed)?;
        let nonce_bytes = URL_SAFE_NO_PAD
            .decode(nonce_b64)
            .map_err(|_| TicketError::Malformed)?;
        let ciphertext = URL_SAFE_NO_PAD
            .decode(ct_b64)
            .map_err(|_| TicketError::Malformed)?;
        if salt.len() != SALT_LEN || nonce_bytes.len() != NONCE_LEN {
            return Err(TicketError::Malformed);
        }

        let subkey = derive_subkey(master, &salt)?;
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&subkey));
        let aad = format!("{TICKET_VERSION}.{kid}");

        let plaintext = cipher
            .decrypt(
                Nonce::from_slice(&nonce_bytes),
                Payload {
                    msg: &ciphertext,
                    aad: aad.as_bytes(),
                },
            )
            .map_err(|_| TicketError::DecryptFailed)?;

        serde_json::from_slice(&plaintext).map_err(|e| TicketError::InvalidPayload(e.to_string()))
    }

    pub fn decrypt_and_verify(
        &self,
        token: &str,
        now_unix: i64,
    ) -> Result<TicketPayload, TicketError> {
        let payload = self.decrypt_allow_expired(token)?;

        if payload.exp <= now_unix {
            return Err(TicketError::Expired);
        }
        // Allow up to 60s clock skew for iat / orig_iat.
        if payload.iat > now_unix + 60 {
            return Err(TicketError::InvalidIssuedAt);
        }
        if let Some(orig) = payload.orig_iat
            && orig > payload.iat + 60
        {
            return Err(TicketError::InvalidIssuedAt);
        }
        // Enforce upper bound on per-ticket TTL and total renewal session age so revocations
        // retained for `max_session_age_secs` can never be outlived by continuous renewals.
        if payload.exp <= payload.iat || payload.exp - payload.iat > self.max_ttl_secs {
            return Err(TicketError::TtlExceeded {
                max_secs: self.max_ttl_secs,
            });
        }
        if now_unix - payload.effective_iat() > self.max_session_age_secs {
            return Err(TicketError::Expired);
        }
        Ok(payload)
    }
}

fn derive_subkey(master_key: &[u8], salt: &[u8]) -> Result<[u8; 32], TicketError> {
    let hk = Hkdf::<Sha256>::new(Some(salt), master_key);
    let mut okm = [0u8; 32];
    hk.expand(HKDF_INFO, &mut okm)
        .map_err(|_| TicketError::DecryptFailed)?;
    Ok(okm)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DerivedMasterKeys {
    pub kid: String,
    pub ticket_key: [u8; 32],
    pub admin_secret: String,
}

/// Derives cryptographically separated ticket encryption key (with deterministic `kid`)
/// and admin endpoint secret from a single `PGLIVEN_SECRET` via HKDF-SHA256.
/// Matches `@pgliven/core`'s `deriveMasterSecretKeys` byte-for-byte.
pub fn derive_master_secret_keys(secret: &str) -> DerivedMasterKeys {
    let hk = Hkdf::<Sha256>::new(Some(MASTER_HKDF_SALT), secret.as_bytes());
    let mut ticket_key = [0u8; 32];
    hk.expand(MASTER_TICKET_INFO, &mut ticket_key)
        .expect("32-byte HKDF-SHA256 output is always valid");

    let mut admin_bytes = [0u8; 32];
    hk.expand(MASTER_ADMIN_INFO, &mut admin_bytes)
        .expect("32-byte HKDF-SHA256 output is always valid");

    let kid_digest = Sha256::digest(ticket_key);
    let kid = format!("s_{}", hex::encode(&kid_digest[..4]));
    let admin_secret = URL_SAFE_NO_PAD.encode(admin_bytes);

    DerivedMasterKeys {
        kid,
        ticket_key,
        admin_secret,
    }
}

/// Constant-time comparison for admin endpoint secret headers (`/poke`, `/revoke`).
pub fn verify_admin_secret(expected: &str, provided: &str) -> bool {
    expected.as_bytes().ct_eq(provided.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_codec() -> TicketCodec {
        let mut keys = HashMap::new();
        keys.insert(
            "k2".into(),
            b"primary-secret-key-at-least-32-bytes!!".to_vec(),
        );
        keys.insert(
            "k1".into(),
            b"rotated-old-key-at-least-32-bytes!!!!!".to_vec(),
        );
        TicketCodec::new("k2".into(), keys)
    }

    fn sample_payload(now: i64) -> TicketPayload {
        TicketPayload {
            sql: "SELECT id, dark_mode FROM settings WHERE org_id = $1".into(),
            params: vec![Some("org_acme".into())],
            pk: vec!["id".into()],
            hash: Some("abc123".into()),
            rls: Some(RlsClaims {
                role: Some("authenticated".into()),
                claims: BTreeMap::from([("request.jwt.claim.sub".into(), "u1".into())]),
            }),
            tags: vec!["user:u1".into(), "org:org_acme".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        }
    }

    #[test]
    fn round_trip_encrypt_and_decrypt() {
        let codec = test_codec();
        let now = 1_795_000_000;
        let payload = sample_payload(now);
        let token = codec.encrypt(&payload).unwrap();
        assert!(token.starts_with("v1.k2."));
        // Browsers must never see raw SQL inside token
        assert!(!token.contains("SELECT"));
        let decoded = codec.decrypt_and_verify(&token, now + 10).unwrap();
        assert_eq!(decoded, payload);
    }

    #[test]
    fn rejects_tampering_expiry_and_excessive_ttl() {
        let codec = test_codec();
        let now = 1_795_000_000;
        let token = codec.encrypt(&sample_payload(now)).unwrap();

        // Tamper with kid (AAD check catches it even if key existed)
        let tampered_kid = token.replacen("v1.k2.", "v1.k1.", 1);
        assert!(matches!(
            codec.decrypt_and_verify(&tampered_kid, now),
            Err(TicketError::DecryptFailed)
        ));

        // Expired token
        assert!(matches!(
            codec.decrypt_and_verify(&token, now + 901),
            Err(TicketError::Expired)
        ));

        // Excessive TTL (> 3600s)
        let mut long_lived = sample_payload(now);
        long_lived.exp = now + 86_400;
        let long_tok = codec.encrypt(&long_lived).unwrap();
        assert!(matches!(
            codec.decrypt_and_verify(&long_tok, now),
            Err(TicketError::TtlExceeded { max_secs: 3600 })
        ));
    }

    #[test]
    fn supports_key_rotation() {
        let mut old_only = HashMap::new();
        old_only.insert(
            "k1".into(),
            b"rotated-old-key-at-least-32-bytes!!!!!".to_vec(),
        );
        let old_codec = TicketCodec::new("k1".into(), old_only);

        let now = 1_795_000_000;
        let payload = sample_payload(now);
        let old_token = old_codec.encrypt(&payload).unwrap();

        let new_codec = test_codec();
        let decoded = new_codec.decrypt_and_verify(&old_token, now + 5).unwrap();
        assert_eq!(decoded, payload);
    }

    #[test]
    fn constant_time_admin_secret_check() {
        assert!(verify_admin_secret("secret-123", "secret-123"));
        assert!(!verify_admin_secret("secret-123", "secret-124"));
        assert!(!verify_admin_secret("secret-123", "short"));
    }

    #[test]
    fn master_secret_hkdf_matches_ts_golden_vector() {
        let derived = derive_master_secret_keys("pgliven-golden-master-secret-32bytes!");
        assert_eq!(derived.kid, "s_adf89b80");
        assert_eq!(
            hex::encode(derived.ticket_key),
            "a9ac0a17ae995e384b1c85a433bbf85d4bf56155e3d00be9b3b45b3c66c41284"
        );
        assert_eq!(
            derived.admin_secret,
            "4OVySv02qpWc_mSlMjTQx0-PKiI3PnXe_NhP8Y4ZZ-M"
        );
    }
}
