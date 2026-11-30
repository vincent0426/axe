//! Bearer-token authentication, wire-compatible with sandboxd: the token is
//! accepted as `Authorization: Bearer <token>` or `X-Sandboxd-Token`, and
//! only its SHA-256 digest is held in memory.

use std::path::Path;
use std::sync::Arc;

use sha2::{Digest, Sha256};

pub const TOKEN_HEADER: &str = "x-sandboxd-token";

#[derive(Clone, Default)]
pub struct Token(Option<Arc<[u8; 32]>>);

impl Token {
    pub fn from_args(sha256_hex: Option<&str>, file: Option<&Path>) -> Result<Self, String> {
        let digest = match (sha256_hex, file) {
            (Some(_), Some(_)) => return Err("--auth-token-sha256 and --auth-token-file are mutually exclusive".into()),
            (Some(hex), None) => {
                let bytes = hex::decode(hex.trim()).map_err(|e| format!("auth token sha256: {e}"))?;
                <[u8; 32]>::try_from(bytes.as_slice())
                    .map_err(|_| format!("auth token sha256: want 32 bytes, got {}", bytes.len()))?
            }
            (None, Some(path)) => {
                #[allow(clippy::disallowed_methods, reason = "the operator's --auth-token-file, not a client path")]
                let raw = std::fs::read_to_string(path).map_err(|e| format!("read auth token file: {e}"))?;
                let token = raw.trim();
                if token.is_empty() {
                    return Err("auth token file is empty".into());
                }
                Sha256::digest(token.as_bytes()).into()
            }
            (None, None) => return Ok(Token(None)),
        };
        Ok(Token(Some(Arc::new(digest))))
    }

    pub fn enabled(&self) -> bool {
        self.0.is_some()
    }

    fn valid(&self, token: &str) -> bool {
        let Some(want) = &self.0 else { return true };
        let got: [u8; 32] = Sha256::digest(token.trim().as_bytes()).into();
        got.iter().zip(want.iter()).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
    }

    fn valid_bearer(&self, header: &str) -> bool {
        header.split_once(' ').is_some_and(|(scheme, cred)| scheme.eq_ignore_ascii_case("bearer") && self.valid(cred))
    }

    /// Whether any presented credential matches.
    pub fn authorized<'a>(
        &self,
        authorization: impl IntoIterator<Item = &'a str>,
        token: impl IntoIterator<Item = &'a str>,
    ) -> bool {
        !self.enabled()
            || authorization.into_iter().any(|h| self.valid_bearer(h))
            || token.into_iter().any(|t| self.valid(t))
    }
}

#[derive(Clone)]
pub struct GrpcAuth(pub Token);

impl tonic::service::Interceptor for GrpcAuth {
    fn call(&mut self, req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        let md = req.metadata();
        let auth = md.get_all("authorization").iter().filter_map(|v| v.to_str().ok());
        let token = md.get_all(TOKEN_HEADER).iter().filter_map(|v| v.to_str().ok());
        if self.0.authorized(auth, token) {
            Ok(req)
        } else {
            Err(tonic::Status::unauthenticated("missing or invalid bearer token"))
        }
    }
}
