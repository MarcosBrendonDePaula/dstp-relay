//! The relay's own key: what proves to the panel that a sync comes from this server's machine.
//! Ed25519; the private half is a file next to the binary and never leaves it.

use std::io::Write;
use std::path::{Path, PathBuf};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
use ed25519_dalek::{Signer, SigningKey};
use sha2::{Digest, Sha256};

pub const KEY_FILE: &str = "dstp-relay.key";
/// The panel the key was paired with: a changed remote config must not send this relay elsewhere.
pub const PIN_FILE: &str = "dstp-relay.paired";

pub struct Identity {
    key: SigningKey,
}

impl Identity {
    fn from_seed(seed: [u8; 32]) -> Self {
        Identity { key: SigningKey::from_bytes(&seed) }
    }

    /// A key that is not written anywhere: the relay still runs when its folder is read-only.
    pub fn temporary() -> std::io::Result<Self> {
        let mut seed = [0u8; 32];
        getrandom::getrandom(&mut seed).map_err(|e| std::io::Error::other(e.to_string()))?;
        Ok(Self::from_seed(seed))
    }

    /// Reads the key in `dir`, making one the first time.
    pub fn load(dir: &Path) -> std::io::Result<Self> {
        let path = dir.join(KEY_FILE);
        match std::fs::read_to_string(&path) {
            Ok(text) => {
                let bytes = B64.decode(text.trim()).map_err(|e| invalid(&path, e))?;
                let seed: [u8; 32] = bytes.try_into().map_err(|_| invalid(&path, "wrong size"))?;
                Ok(Self::from_seed(seed))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let mut seed = [0u8; 32];
                getrandom::getrandom(&mut seed).map_err(|e| std::io::Error::other(e.to_string()))?;
                let mut options = std::fs::OpenOptions::new();
                options.write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                options.open(&path)?.write_all(B64.encode(seed).as_bytes())?;
                Ok(Self::from_seed(seed))
            }
            Err(e) => Err(e),
        }
    }

    pub fn public_key(&self) -> String {
        B64.encode(self.key.verifying_key().to_bytes())
    }

    fn sign(&self, message: &str) -> String {
        B64.encode(self.key.sign(message.as_bytes()).to_bytes())
    }

    // The strings are the panel's (app/server/services/relayKeys.ts): change both together.
    pub fn sign_pair(&self, code: &str) -> String {
        self.sign(&format!("dstp-pair\n{}\n{}", code, self.public_key()))
    }

    pub fn sign_ws(&self, nonce: &str, time: i64) -> String {
        self.sign(&format!("dstp-ws\n{}\n{}", nonce, time))
    }

    pub fn sign_http(&self, path: &str, time: i64, body: &[u8]) -> String {
        let hash: String = Sha256::digest(body).iter().map(|b| format!("{:02x}", b)).collect();
        self.sign(&format!("dstp-http\nPOST\n{}\n{}\n{}", path, time, hash))
    }
}

fn invalid(path: &Path, why: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, format!("{}: {}", path.display(), why))
}

/// Where the key and the pin live: next to the binary, or the current folder.
pub fn home() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|e| e.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn pinned(dir: &Path) -> Option<String> {
    std::fs::read_to_string(dir.join(PIN_FILE)).ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

pub fn pin(dir: &Path, upstream: &str) -> std::io::Result<()> {
    std::fs::write(dir.join(PIN_FILE), upstream)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The panel's test (routes/relay-keys.test.ts) carries these: `cargo test -- --nocapture` prints them.
    #[test]
    fn vector() {
        let id = Identity::from_seed([7u8; 32]);
        let time = 1_798_550_000_000i64;
        println!("key: '{}',", id.public_key());
        println!("http: '{}',", id.sign_http("/api/dst/sync", time, b"{\"server_id\":\"dst-abc\"}"));
        println!("ws: '{}',", id.sign_ws("nonce-de-teste", time));
        println!("pair: '{}',", id.sign_pair("ABCD2345"));
        assert_eq!(id.public_key().len(), 43);
        assert_eq!(id.sign_ws("n", 1).len(), 86);
    }

    #[test]
    fn key_survives_restarts() {
        let dir = std::env::temp_dir().join(format!("dstp-relay-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let first = Identity::load(&dir).unwrap().public_key();
        assert_eq!(Identity::load(&dir).unwrap().public_key(), first);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
