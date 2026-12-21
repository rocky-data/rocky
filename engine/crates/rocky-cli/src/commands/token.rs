//! `rocky token new`: make a named token for `rocky serve --token-file`.
//!
//! ```text
//!   stderr ◀── secret: rocky_<64 hex>     for the token's owner, once
//!   stdout ◀── [[token]] ...              for the token file; holds a digest
//! ```
//!
//! The two go to different streams so that `>> tokens.toml` never stores the
//! secret. There is no JSON form: it would put the secret in a document that
//! callers log. Nothing here may pass the secret to `tracing` or an error.

use std::io::Write;

use anyhow::{Context, Result};
pub use rocky_server::token_file::NewToken;

/// Make the token, then write the secret to `err` and the entry to `out`.
///
/// # Errors
///
/// A field that breaks a rule, before anything is written. A failed write of
/// the secret, before the entry is written.
pub fn run_token_new(request: &NewToken, out: &mut impl Write, err: &mut impl Write) -> Result<()> {
    let minted = request
        .mint(chrono::Utc::now())
        .context("no token was made")?;
    // The secret first: an entry whose secret nobody saw is a dead entry.
    writeln!(err, "secret: {}", minted.secret)
        .and_then(|()| {
            writeln!(
                err,
                "note: Rocky does not store this secret or show it again. Give it to its owner, \
                 and add the entry to the token file."
            )
        })
        .and_then(|()| err.flush())
        .context("could not write the secret, so no entry was printed")?;
    // The blank line keeps `>>` safe on a file with no final newline.
    write!(out, "\n{}", minted.entry)
        .and_then(|()| out.flush())
        .context("could not write the entry: discard the secret and run the command again")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rocky_core::config::PolicyPrincipal;
    use rocky_server::auth::TokenScope;

    struct Broken;

    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("closed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn request() -> NewToken {
        NewToken {
            token_id: "alice-1".to_string(),
            name: "alice".to_string(),
            class: PolicyPrincipal::Human,
            scope: TokenScope::Full,
            expires: "never".to_string(),
        }
    }

    #[test]
    fn no_entry_is_printed_when_the_secret_could_not_be_shown() {
        let mut out = Vec::new();
        assert!(run_token_new(&request(), &mut out, &mut Broken).is_err());
        assert!(out.is_empty());
    }

    #[test]
    fn a_failed_entry_write_does_not_repeat_the_secret() {
        let mut err = Vec::new();
        let error = run_token_new(&request(), &mut Broken, &mut err).unwrap_err();
        let shown = String::from_utf8(err).unwrap();
        let secret = shown
            .lines()
            .find_map(|l| l.strip_prefix("secret: "))
            .unwrap();
        assert!(!format!("{error:?}").contains(secret));
    }
}
