//! Quark OSS parallel multipart: sign and send the state of the file prefix
//! *before* each part. This is not the finalized SHA-1 of the previous part.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Serialize;
use sha1::{Digest, Sha1, digest::common::hazmat::SerializableState};

pub(crate) const BLOCK_SIZE: usize = 64;

#[derive(Serialize)]
struct HashContext {
    hash_type: &'static str,
    h0: String,
    h1: String,
    h2: String,
    h3: String,
    h4: String,
    #[serde(rename = "Nl")]
    nl: String,
    #[serde(rename = "Nh")]
    nh: String,
    data: &'static str,
    num: &'static str,
}

impl HashContext {
    fn from_prefix(hash: &Sha1, bytes: u64) -> Self {
        // sha1 0.11.0 SerializableState starts with the five little-endian
        // words of Sha1Core. Never inspect Rust struct layout or pad the prefix.
        let state = hash.serialize();
        let word = |i: usize| {
            u32::from_le_bytes(state[i..i + 4].try_into().unwrap()).to_string()
        };
        // OSS counts bits; the low half wraps every 512 MiB.
        let bits = bytes * 8;
        Self {
            hash_type: "sha1",
            h0: word(0),
            h1: word(4),
            h2: word(8),
            h3: word(12),
            h4: word(16),
            nl: (bits as u32).to_string(),
            nh: (bits >> 32).to_string(),
            data: "",
            num: "0",
        }
    }
}

/// Owned by the sequential producer, never shared between upload tasks.
#[derive(Default)]
pub(crate) struct PartHasher {
    sha1: Sha1,
    bytes: u64,
}

impl PartHasher {
    /// Only the final part may be shorter than a whole number of SHA-1 blocks.
    pub(crate) fn push(&mut self, part: &[u8], parallel: bool) -> Option<String> {
        let context = (parallel && self.bytes != 0).then(|| {
            debug_assert_eq!(self.bytes % BLOCK_SIZE as u64, 0);
            let ctx = HashContext::from_prefix(&self.sha1, self.bytes);
            STANDARD.encode(serde_json::to_vec(&ctx).expect("string fields are serializable"))
        });
        self.sha1.update(part);
        self.bytes += part.len() as u64;
        context
    }

    pub(crate) fn hex(&self) -> String {
        hex::encode(self.sha1.clone().finalize())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshots_precede_each_part_and_match_openssl() {
        let mut hasher = PartHasher::default();
        assert_eq!(hasher.push(&[b'a'; 64], true), None);
        let second = hasher.push(&[b'b'; 64], true).unwrap();
        let third = hasher.push(b"tail", true).unwrap();
        let decode = |s| String::from_utf8(STANDARD.decode(s).unwrap()).unwrap();
        // Independent vectors from OpenSSL SHA1_Update on the same prefixes.
        assert_eq!(decode(second), r#"{"hash_type":"sha1","h0":"3662244075","h1":"775388191","h2":"2286849874","h3":"2203208683","h4":"3880697277","Nl":"512","Nh":"0","data":"","num":"0"}"#);
        assert_eq!(decode(third), r#"{"hash_type":"sha1","h0":"425962248","h1":"2169300158","h2":"606104783","h3":"2874326115","h4":"2630014229","Nl":"1024","Nh":"0","data":"","num":"0"}"#);
        let all = [[b'a'; 64].as_slice(), &[b'b'; 64], b"tail"].concat();
        assert_eq!(hasher.hex(), hex::encode(Sha1::digest(all)));
    }

    #[test]
    fn serial_has_no_header_and_long_prefix_uses_high_bits() {
        let mut hasher = PartHasher::default();
        assert!(hasher.push(&[0; 64], false).is_none());
        assert!(hasher.push(&[1; 64], false).is_none());
        let ctx = HashContext::from_prefix(&hasher.sha1, (1 << 29) + 128);
        assert_eq!((ctx.nl.as_str(), ctx.nh.as_str()), ("1024", "1"));
    }
}
