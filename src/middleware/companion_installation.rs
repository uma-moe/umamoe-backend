//! Requests signed by one companion installation.
//!
//! The private key never leaves the player's PC. The signature covers the method, the path, the time,
//! the hash of the body and what the companion saw of the game server, so none of them can be changed
//! or moved to another request.

use axum::http::HeaderMap;
use ed25519_dalek::{Signature, VerifyingKey};

pub const KEY_HEADER: &str = "X-Companion-Key";
pub const PROOF_HEADER: &str = "X-Companion-Proof";
pub const TIMESTAMP_HEADER: &str = "X-Companion-Timestamp";
pub const BODY_HASH_HEADER: &str = "X-Companion-Body-SHA256";
pub const SERVER_CHECK_HEADER: &str = "X-Companion-Server-Verified";

const MESSAGE_VERSION: &str = "umamoe-installation-v1";
const MAX_CLOCK_DIFFERENCE_SECS: u64 = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProofError {
    Malformed,
    ClockOff,
    WrongSignature,
}

impl ProofError {
    pub fn code(self) -> &'static str {
        match self {
            Self::Malformed => "companion_proof_malformed",
            Self::ClockOff => "companion_clock_off",
            Self::WrongSignature => "companion_proof_invalid",
        }
    }
}

pub fn is_signed(headers: &HeaderMap) -> bool {
    headers.contains_key(KEY_HEADER)
}

pub fn body_hash(headers: &HeaderMap) -> Option<&str> {
    headers.get(BODY_HASH_HEADER)?.to_str().ok()
}

/// The key that signed this request. The caller still has to compare the body with `body_hash`.
pub fn signer(
    headers: &HeaderMap,
    method: &str,
    path: &str,
    now: i64,
) -> Result<[u8; 32], ProofError> {
    let field = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .ok_or(ProofError::Malformed)
    };
    let key: [u8; 32] = fixed_hex(field(KEY_HEADER)?)?;
    let signature: [u8; 64] = fixed_hex(field(PROOF_HEADER)?)?;
    let hash = field(BODY_HASH_HEADER)?;
    fixed_hex::<32>(hash)?;
    let timestamp_text = field(TIMESTAMP_HEADER)?;
    let timestamp: i64 = timestamp_text.parse().map_err(|_| ProofError::Malformed)?;

    let message = format!(
        "{MESSAGE_VERSION}\n{method}\n{path}\n{timestamp_text}\n{}\n{hash}",
        field(SERVER_CHECK_HEADER)?
    );
    VerifyingKey::from_bytes(&key)
        .map_err(|_| ProofError::Malformed)?
        .verify_strict(message.as_bytes(), &Signature::from_bytes(&signature))
        .map_err(|_| ProofError::WrongSignature)?;

    // Checked last, so only the holder of the key learns that nothing but the clock is wrong.
    if now.abs_diff(timestamp) > MAX_CLOCK_DIFFERENCE_SECS {
        return Err(ProofError::ClockOff);
    }
    Ok(key)
}

fn fixed_hex<const LEN: usize>(text: &str) -> Result<[u8; LEN], ProofError> {
    let mut bytes = [0; LEN];
    hex::decode_to_slice(text, &mut bytes).map_err(|_| ProofError::Malformed)?;
    Ok(bytes)
}

#[cfg(test)]
pub mod test_signer {
    use super::*;
    use axum::http::HeaderValue;
    use ed25519_dalek::{Signer as _, SigningKey};
    use sha2::{Digest, Sha256};

    pub fn key(seed: u8) -> SigningKey {
        SigningKey::from_bytes(&[seed; 32])
    }

    pub fn sign(
        key: &SigningKey,
        method: &str,
        path: &str,
        timestamp: i64,
        server_check: &str,
        body: &[u8],
    ) -> HeaderMap {
        let hash = hex::encode(Sha256::digest(body));
        let message =
            format!("{MESSAGE_VERSION}\n{method}\n{path}\n{timestamp}\n{server_check}\n{hash}");
        let proof = key.sign(message.as_bytes()).to_bytes();
        [
            (KEY_HEADER, hex::encode(key.verifying_key().as_bytes())),
            (PROOF_HEADER, hex::encode(proof)),
            (TIMESTAMP_HEADER, timestamp.to_string()),
            (BODY_HASH_HEADER, hash),
            (SERVER_CHECK_HEADER, server_check.to_owned()),
        ]
        .into_iter()
        .map(|(name, value)| {
            (
                name.parse().unwrap(),
                HeaderValue::from_str(&value).unwrap(),
            )
        })
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{test_signer::*, *};

    const NOW: i64 = 1_798_329_600;
    const PATH: &str = "/ingest/batch";

    fn signed() -> HeaderMap {
        sign(&key(7), "POST", PATH, NOW, "official", b"{}")
    }

    #[test]
    fn an_honest_request_names_its_key() {
        assert_eq!(
            signer(&signed(), "POST", PATH, NOW),
            Ok(*key(7).verifying_key().as_bytes())
        );
    }

    #[test]
    fn the_message_is_the_one_the_companion_signs() {
        // The companion's own test expects the same text.
        assert_eq!(
            signed()[PROOF_HEADER],
            "ae6055be08172bda0741119a816c7136c00c0d747ff604bb23e2a468bbbf4a1c\
             653890db05b3bcd1f2664a92455971899cec7d1457bb23355dc2beb17f147c00"
        );
    }

    #[test]
    fn nothing_signed_can_be_changed() {
        for (name, value) in [
            (SERVER_CHECK_HEADER, "unverified"),
            (TIMESTAMP_HEADER, "1798329601"),
            (BODY_HASH_HEADER, &hex::encode([1; 32])),
            (KEY_HEADER, &hex::encode(key(8).verifying_key().as_bytes())),
        ] {
            let mut headers = signed();
            headers.insert(
                name.parse::<axum::http::HeaderName>().unwrap(),
                value.parse().unwrap(),
            );
            assert_eq!(
                signer(&headers, "POST", PATH, NOW),
                Err(ProofError::WrongSignature),
                "{name}"
            );
        }
        for (method, path) in [("PUT", PATH), ("POST", "/ingest/profile")] {
            assert_eq!(
                signer(&signed(), method, path, NOW),
                Err(ProofError::WrongSignature)
            );
        }
    }

    #[test]
    fn missing_or_broken_parts_are_refused() {
        for name in [
            KEY_HEADER,
            PROOF_HEADER,
            TIMESTAMP_HEADER,
            BODY_HASH_HEADER,
            SERVER_CHECK_HEADER,
        ] {
            let mut headers = signed();
            headers.remove(name);
            assert!(signer(&headers, "POST", PATH, NOW).is_err(), "{name}");
            headers.insert(
                name.parse::<axum::http::HeaderName>().unwrap(),
                "zz".parse().unwrap(),
            );
            assert!(signer(&headers, "POST", PATH, NOW).is_err(), "{name}");
        }
    }

    #[test]
    fn a_key_that_fits_every_signature_is_refused() {
        // The identity point verifies forged signatures unless the check is strict.
        let mut headers = signed();
        let mut identity = [0; 32];
        identity[0] = 1;
        let mut signature = [0; 64];
        signature[0] = 1;
        headers.insert("x-companion-key", hex::encode(identity).parse().unwrap());
        headers.insert("x-companion-proof", hex::encode(signature).parse().unwrap());
        assert_eq!(
            signer(&headers, "POST", PATH, NOW),
            Err(ProofError::WrongSignature)
        );
    }

    #[test]
    fn only_a_wrong_clock_is_reported_as_one() {
        assert!(signer(&signed(), "POST", PATH, NOW + 300).is_ok());
        for now in [NOW + 301, NOW - 301, i64::MIN] {
            assert_eq!(
                signer(&signed(), "POST", PATH, now),
                Err(ProofError::ClockOff)
            );
        }
        let mut forged = signed();
        forged.insert("x-companion-server-verified", "x".parse().unwrap());
        assert_eq!(
            signer(&forged, "POST", PATH, NOW + 301),
            Err(ProofError::WrongSignature)
        );
    }
}
