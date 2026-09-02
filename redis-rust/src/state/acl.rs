//! ACL state & password hashing — port of `app/security.py` and the ACL parts
//! of `app/models.py` (`meta.acl`) + `handler._handle_acl_command`.
//!
//! ## How the Python ACL model works (reproduced here)
//!
//! ```python
//! acl = {
//!     "loggedin": {client_id: user},          # sessions that passed AUTH
//!     "default": {"flags": ["nopass"], "passwords": []},
//! }
//! ```
//!
//! * A user with **zero passwords** requires no login: every connection is
//!   auto-logged-in (see `session.rs`).
//! * A user with ≥1 password requires `AUTH user pass` (SHA-256 hex compare)
//!   before any other command; until then commands fail with `NOAUTH`.
//! * `ACL GETUSER` prints flags + passwords; when passwords exist the
//!   `nopass` flag is **removed from the output list** (Q15 — and since the
//!   Python code mutates the stored list, it is sticky for later calls too).
//! * `ACL SETUSER user <password-arg>` strips the first character of the
//!   password arg (`msg[3].decode()[1:]` — clients pass `>secret`; the `>`
//!   is Redis's ACL "add password" marker) and appends the SHA-256 hex.

use std::collections::HashMap;

use bytes::Bytes;
use sha2::{Digest, Sha256};

/// One user entry — PY: `meta.acl[user]` dict.
#[derive(Debug, Clone, Default)]
pub struct AclUser {
    /// e.g. `["nopass"]`. Mutated by GETUSER (Q15) — we mirror that.
    pub flags: Vec<String>,
    /// SHA-256 hex digests.
    pub passwords: Vec<String>,
}

/// Whole ACL state — PY: `meta.acl`.
#[derive(Debug, Clone, Default)]
pub struct AclState {
    /// client_id → logged-in user name.
    pub loggedin: HashMap<String, String>,
    /// user name → user record.
    pub users: HashMap<String, AclUser>,
}

impl AclState {
    /// The state Python builds in `build_server_meta`.
    pub fn new_default() -> Self {
        let mut users = HashMap::new();
        users.insert(
            "default".to_string(),
            AclUser {
                flags: vec!["nopass".to_string()],
                passwords: Vec::new(),
            },
        );
        Self {
            loggedin: HashMap::new(),
            users,
        }
    }

    pub fn user(&self, name: &str) -> Option<&AclUser> {
        self.users.get(name)
    }

    pub fn user_mut(&mut self, name: &str) -> &mut AclUser {
        self.users.entry(name.to_string()).or_default()
    }

    /// Does this user exist? (AUTH on an unknown user would KeyError in
    /// Python and kill the connection; the handler treats it as a normal
    /// failed login — see handler/acl_cmds.rs.)
    pub fn has_user(&self, name: &str) -> bool {
        self.users.contains_key(name)
    }
}

/// SHA-256 hex digest — PY: `hashlib.sha256(data.encode()).hexdigest()`.
pub fn get_hash(data: &str) -> String {
    let digest = Sha256::digest(data.as_bytes());
    // Python's hexdigest is lowercase hex.
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{:02x}", b));
    }
    out
}

/// Hash a `Bytes` value (AUTH decodes the wire arg first — non-UTF8 becomes
/// a lossy string, matching Python's `.decode()` failure behavior loosely).
pub fn get_hash_bytes(data: &Bytes) -> String {
    get_hash(&String::from_utf8_lossy(data))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_python() {
        // hashlib.sha256(b"secret").hexdigest()
        assert_eq!(
            get_hash("secret"),
            "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b"
        );
        // hashlib.sha256(b"").hexdigest()
        assert_eq!(
            get_hash(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn default_state_has_nopass_default() {
        let st = AclState::new_default();
        let u = st.user("default").unwrap();
        assert!(u.passwords.is_empty());
        assert_eq!(u.flags, vec!["nopass"]);
    }
}