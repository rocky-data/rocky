//! The person behind an HTTP job, handed by `rocky serve` to the job's process.
//!
//! The server checks a named token, then starts `rocky <verb>` for the job. It
//! gives that child the holder's name as one JSON line on stdin, and the
//! [`CALLER_FROM_STDIN_FLAG`] flag that says to read it.
//!
//! The child reads the line once, before it starts any process ([`adopt`]). A
//! hook, an adapter or a git call started later finds an empty stdin, and
//! neither the flag nor a variable names the person, so it cannot act as them
//! by accident. This is not a proof: any process on the host can pass the same
//! flag and line (`docs/adr/ADR-IDENTITY-WRITES.md`, sections 1 and 3).
//!
//! The holder's class does not travel here. It stays in `ROCKY_PRINCIPAL`,
//! which a process the job starts does inherit, so an agent's job stays an
//! agent's all the way down.

use std::io::BufRead;
use std::sync::OnceLock;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::config::{PrincipalId, PrincipalIdError, PrincipalIdSource, PrincipalRef};

/// The hidden flag that tells a job's process to read its caller from stdin.
pub const CALLER_FROM_STDIN_FLAG: &str = "--caller-from-stdin";

/// The most bytes the line may take. A name and a token id are far smaller,
/// and the line must fit a pipe's buffer, because the server writes it before
/// the child exists.
const MAX_LINE_BYTES: usize = 4096;

/// The line itself.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HandedCaller {
    name: String,
    token_id: String,
}

/// Why a handed caller was refused.
#[derive(Debug, Error)]
pub enum ServeCallerError {
    /// stdin could not be read.
    #[error("cannot read the caller from stdin: {0}")]
    Io(#[from] std::io::Error),
    /// The line is missing, cut off or too long.
    #[error("the caller on stdin is missing or cut off")]
    Incomplete,
    /// The line is not the expected JSON.
    #[error("the caller on stdin is not valid: {0}")]
    Malformed(#[from] serde_json::Error),
    /// The name is not a valid principal id.
    #[error("the caller on stdin has an invalid name: {0}")]
    Name(#[from] PrincipalIdError),
    /// The token id is empty.
    #[error("the caller on stdin has no token id")]
    NoTokenId,
    /// The line is longer than the child would accept.
    #[error("the caller is too long to hand to a job")]
    TooLong,
    /// A caller was already adopted.
    #[error("this process already has a caller")]
    AlreadyAdopted,
}

/// The line the server writes for `name` and `token_id`.
///
/// # Errors
///
/// Refuses a caller whose line the child would refuse as too long.
pub fn encode(name: &PrincipalId, token_id: &str) -> Result<Vec<u8>, ServeCallerError> {
    let mut line = serde_json::to_vec(&HandedCaller {
        name: name.to_string(),
        token_id: token_id.to_string(),
    })?;
    line.push(b'\n');
    if line.len() > MAX_LINE_BYTES {
        return Err(ServeCallerError::TooLong);
    }
    Ok(line)
}

/// Read one line and check it. The line must end in a newline, so a line that
/// was cut off is refused and never read as a shorter name.
fn decode(input: impl BufRead) -> Result<PrincipalRef, ServeCallerError> {
    let mut line = Vec::new();
    input
        .take(MAX_LINE_BYTES as u64)
        .read_until(b'\n', &mut line)?;
    if line.pop() != Some(b'\n') {
        return Err(ServeCallerError::Incomplete);
    }
    let caller: HandedCaller = serde_json::from_slice(&line)?;
    if caller.token_id.is_empty() {
        return Err(ServeCallerError::NoTokenId);
    }
    Ok(PrincipalRef {
        id: PrincipalId::parse_asserted(&caller.name)?,
        source: PrincipalIdSource::ServeToken,
        token_id: Some(caller.token_id),
    })
}

static CALLER: OnceLock<PrincipalRef> = OnceLock::new();

/// Read the caller from `input` and make it this process's caller.
///
/// Only the `rocky` binary calls this, first thing, when it was started with
/// [`CALLER_FROM_STDIN_FLAG`].
///
/// # Errors
///
/// Refuses anything but one complete, valid line. The job then fails: a row
/// that should name a person is never written as `unnamed`.
pub fn adopt(input: impl BufRead) -> Result<(), ServeCallerError> {
    CALLER
        .set(decode(input)?)
        .map_err(|_| ServeCallerError::AlreadyAdopted)
}

/// The person this process acts for, when `rocky serve` handed one over.
#[must_use]
pub fn current() -> Option<&'static PrincipalRef> {
    CALLER.get()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_caller_round_trips_and_nothing_after_the_line_is_read_as_one() {
        let name = PrincipalId::parse_asserted("alice").unwrap();
        let mut line = encode(&name, "alice-1").unwrap();
        line.extend_from_slice(b"{\"name\":\"bob\",\"token_id\":\"b\"}\n");
        let caller = decode(line.as_slice()).unwrap();
        assert_eq!(caller.id.as_str(), "alice");
        assert_eq!(caller.source, PrincipalIdSource::ServeToken);
        assert_eq!(caller.token_id.as_deref(), Some("alice-1"));
    }

    #[test]
    fn a_line_cut_at_any_byte_is_refused() {
        let name = PrincipalId::parse_asserted("alice").unwrap();
        let line = encode(&name, "alice-1").unwrap();
        for cut in 0..line.len() {
            assert!(
                matches!(decode(&line[..cut]), Err(ServeCallerError::Incomplete)),
                "cut at {cut}"
            );
        }
    }

    #[test]
    fn a_bad_line_is_refused() {
        for bad in [
            r#"{"name":"unnamed","token_id":"t"}"#,
            r#"{"name":"mcp-default","token_id":"t"}"#,
            r#"{"name":"Alice","token_id":"t"}"#,
            r#"{"name":"alice","token_id":""}"#,
            r#"{"name":"alice"}"#,
            r#"{"name":"alice","token_id":"t","class":"human"}"#,
            "alice",
            "",
        ] {
            assert!(decode(format!("{bad}\n").as_bytes()).is_err(), "{bad}");
        }
        let name = PrincipalId::parse_asserted("alice").unwrap();
        assert!(encode(&name, &"t".repeat(MAX_LINE_BYTES)).is_err());
    }
}
