//! The browser UI's server-side contract: where its files come from, which
//! `Host` and `Origin` values a server accepts (with or without `--ui`), and
//! the headers every UI response carries.
//!
//! The routes themselves live in `rocky_cli::ui`, next to the API router,
//! and the embedded files live there too, behind the `ui` cargo feature.
//! This module has no feature gate, so the guard and the headers are
//! testable in every build, with an in-memory file set.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

/// One file the UI serves, with the type the browser must be told.
pub struct UiFile {
    pub bytes: Cow<'static, [u8]>,
    pub content_type: &'static str,
}

/// Where the UI's files come from. The `ui` feature embeds `engine/ui/dist`;
/// tests use [`InMemoryAssets`].
pub trait UiAssetSource: Send + Sync {
    /// The file at `path` (relative to `dist/`, no leading slash), or `None`.
    fn read(&self, path: &str) -> Option<Cow<'static, [u8]>>;
}

/// An in-memory file set, for tests and for embedders that build their own.
pub struct InMemoryAssets(pub BTreeMap<String, Vec<u8>>);

impl UiAssetSource for InMemoryAssets {
    fn read(&self, path: &str) -> Option<Cow<'static, [u8]>> {
        self.0.get(path).map(|bytes| Cow::Owned(bytes.clone()))
    }
}

/// The `--ui` configuration on the server state. `None` on the state means
/// the UI routes do not exist. The `Host`/`Origin` guard is configured apart
/// from it, in [`HostGuard`], because it also runs without `--ui`.
pub struct UiConfig {
    /// The files under `/ui/`.
    pub assets: Arc<dyn UiAssetSource>,
}

impl UiConfig {
    /// The file at `path`, typed by its extension.
    pub fn file(&self, path: &str) -> Option<UiFile> {
        self.assets.read(path).map(|bytes| UiFile {
            bytes,
            content_type: content_type_for(path),
        })
    }
}

/// The `Host` and `Origin` values a `rocky serve` accepts
/// (`rocky_server::auth::require_known_host`).
///
/// `rocky serve` installs one on every loopback bind, on every `--ui` bind and
/// with `--tls-terminated`. A loopback server is reachable from a browser on the same machine,
/// and a name can be pointed at `127.0.0.1` by an attacker's DNS (rebinding),
/// so the server must answer only requests that name it (#2322). A
/// non-loopback bind with neither flag has none: it is reached by names the
/// server cannot know (a container's service name, a pod IP), and it must
/// carry a token anyway.
pub struct HostGuard {
    /// The `--host` the server bound; a `Host` header naming it is accepted.
    pub bind_host: String,
    /// Extra `Host` values to accept (`--allowed-host`), for a reverse proxy.
    pub allowed_hosts: Vec<String>,
    /// The operator stated that TLS is terminated in front of this server
    /// (`--tls-terminated`). The server cannot check it. It makes the session
    /// cookie `Secure` whatever the proxy sends, and a page loaded over plain
    /// `http` may not sign in or write ([`Self::write_origin_allowed`]).
    pub tls_terminated: bool,
}

impl HostGuard {
    /// Whether the page at `origin` may sign in, or write with the session
    /// cookie, on a request that names `host`:
    /// [`crate::ui_session::write_origin_allowed`], and with
    /// `--tls-terminated` also an `https` origin. A loopback origin may stay
    /// `http`: it is a port-forward or the host itself, not a network path.
    pub fn write_origin_allowed(
        &self,
        origin: &str,
        host: Option<&str>,
        allowed_origins: &[String],
    ) -> bool {
        if !crate::ui_session::write_origin_allowed(origin, host, allowed_origins) {
            return false;
        }
        if !self.tls_terminated {
            return true;
        }
        origin
            .trim()
            .split_once("://")
            .is_some_and(|(scheme, authority)| {
                scheme.eq_ignore_ascii_case("https")
                    || is_loopback_name(&host_key(authority.trim_end_matches('/')))
            })
    }

    /// Whether a `Host` header value names this server: loopback by any of
    /// its names, the bind host, or an `--allowed-host` entry. The port is
    /// ignored; a proxy may rewrite it.
    pub fn host_allowed(&self, host_header: &str) -> bool {
        let host = host_key(host_header);
        if host.is_empty() {
            return false;
        }
        if is_loopback_name(&host) {
            return true;
        }
        if host == host_key(&self.bind_host) {
            return true;
        }
        self.allowed_hosts
            .iter()
            .any(|allowed| host_key(allowed) == host)
    }

    /// Whether a present `Origin` header may reach this server: an exact
    /// `--allowed-origin` entry, or an `http`/`https` origin whose host
    /// passes [`Self::host_allowed`] (the page the server itself served).
    /// The opaque origin `null` never passes.
    pub fn origin_allowed(&self, origin: &str, allowed_origins: &[String]) -> bool {
        let origin = origin.trim();
        if origin.is_empty() || origin.eq_ignore_ascii_case("null") {
            return false;
        }
        if allowed_origins
            .iter()
            .any(|allowed| allowed.trim_end_matches('/').eq_ignore_ascii_case(origin))
        {
            return true;
        }
        let Some((scheme, authority)) = origin.split_once("://") else {
            return false;
        };
        if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) {
            return false;
        }
        // An origin has no path, but be strict about a trailing one.
        let authority = authority.trim_end_matches('/');
        if authority.contains('/') {
            return false;
        }
        self.host_allowed(authority)
    }
}

/// Whether a [`host_key`] is one of the loopback names.
fn is_loopback_name(host: &str) -> bool {
    matches!(host, "localhost" | "127.0.0.1" | "::1")
}

/// Whether an `--allowed-host` entry names something other than this machine,
/// so it can be the name of a proxy in front.
pub fn names_another_host(entry: &str) -> bool {
    let host = host_key(entry);
    !host.is_empty() && !is_loopback_name(&host)
}

/// The value two hosts are compared by: the port removed, IPv6 brackets
/// stripped, lowercased. `[fd00::1]:8080`, `[fd00::1]` and `fd00::1` all key
/// to `fd00::1`.
///
/// The brackets are why this exists. A `Host` header carries an IPv6 literal
/// bracketed, because the URL it came from must bracket it — that is what
/// `serve --ui` prints. A `--host` / `--allowed-host` value carries the same
/// address bare, because a command-line argument is not a URL. Comparing the
/// two forms directly made the one address the server advertises for a
/// non-loopback IPv6 bind an address the same server then refused with 421
/// (#1993). `[::1]` escaped that only because it was special-cased by name.
///
/// A bracketed authority is parsed STRICTLY, and this is the part that has to
/// stay strict. The brackets are removed only when what is inside them is a
/// real IPv6 literal AND what follows the `]` is nothing or a `:port`. Any
/// other bracketed text keys to itself, so it matches only an identical
/// configured value and can never reduce to a trusted host.
///
/// Reviewing the first version of this function found why that matters.
/// [`host_without_port`] returns `&authority[..end + 2]`, which DISCARDS
/// whatever follows the first `]`. Stripping a matched pair after that meant
/// `[rocky.internal]evil` arrived as `[rocky.internal]` and keyed to
/// `rocky.internal` — the bind host. `[localhost]x` and `[127.0.0.1]x` reached
/// the loopback arm the same way, and `origin_allowed` inherited all of it.
/// Every one of those was refused before #1993, so the normalisation, not the
/// deleted `"[::1]"` match arm, was the widening. Parsing here instead of
/// reusing the truncating helper is what closes it.
///
/// A zone id (`[fe80::1%25eth0]`) does not parse as an IPv6 literal and so is
/// refused rather than trusted. That matches the behaviour before #1993.
fn host_key(authority: &str) -> String {
    let authority = authority.trim();
    let Some(rest) = authority.strip_prefix('[') else {
        return host_without_port(authority).to_ascii_lowercase();
    };
    let Some(end) = rest.find(']') else {
        return authority.to_ascii_lowercase();
    };
    let (inside, after) = (&rest[..end], &rest[end + 1..]);
    let port_ok = after.is_empty()
        || matches!(after.strip_prefix(':'), Some(p) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    if port_ok && inside.parse::<std::net::Ipv6Addr>().is_ok() {
        return inside.to_ascii_lowercase();
    }
    authority.to_ascii_lowercase()
}

/// Strip an optional `:port` from a host or authority, keeping IPv6
/// brackets: `127.0.0.1:8080` → `127.0.0.1`, `[::1]:8080` → `[::1]`.
pub fn host_without_port(authority: &str) -> &str {
    if let Some(rest) = authority.strip_prefix('[') {
        return match rest.find(']') {
            Some(end) => &authority[..end + 2],
            None => authority,
        };
    }
    match authority.rsplit_once(':') {
        // A bare IPv6 literal without brackets has several colons; leave it.
        Some((host, port)) if !host.contains(':') && port.bytes().all(|b| b.is_ascii_digit()) => {
            host
        }
        _ => authority,
    }
}

/// The `Content-Type` for a file the UI serves, by extension. Unknown
/// extensions are served as bytes, never sniffed (the responses say so).
pub fn content_type_for(path: &str) -> &'static str {
    match path
        .rsplit('.')
        .next()
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json" | "map" | "webmanifest") => "application/json; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("ico") => "image/x-icon",
        Some("woff2") => "font/woff2",
        Some("woff") => "font/woff",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

/// The headers every UI response carries. Scripts, styles, images, fonts and
/// connections come from the server's own origin only; the page cannot be
/// framed; nothing is sniffed; no referrer leaves. The one allowance, inline
/// styles, is for React Flow's positioned nodes.
pub const UI_SECURITY_HEADERS: &[(&str, &str)] = &[
    (
        "content-security-policy",
        "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
         img-src 'self' data:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; \
         base-uri 'none'; form-action 'self'; object-src 'none'",
    ),
    ("x-frame-options", "DENY"),
    ("x-content-type-options", "nosniff"),
    ("referrer-policy", "no-referrer"),
];

#[cfg(test)]
mod tests {
    use super::*;

    fn config(bind_host: &str, allowed_hosts: &[&str]) -> HostGuard {
        HostGuard {
            bind_host: bind_host.to_string(),
            allowed_hosts: allowed_hosts.iter().map(ToString::to_string).collect(),
            tls_terminated: false,
        }
    }

    /// With `--tls-terminated`, a page that came over plain http may not
    /// write, even when an `--allowed-origin` entry lists it. Loopback may.
    #[test]
    fn a_tls_terminated_server_takes_writes_from_https_or_loopback_pages() {
        let listed = vec!["http://portal.example.test".to_string()];
        let open = config("0.0.0.0", &["ui.internal"]);
        let tls = HostGuard {
            tls_terminated: true,
            ..config("0.0.0.0", &["ui.internal"])
        };
        for (origin, host, with_tls) in [
            ("https://ui.internal", "ui.internal", true),
            ("http://ui.internal", "ui.internal", false),
            ("http://portal.example.test", "ui.internal", false),
            ("http://localhost:8080", "localhost:8080", true),
            ("http://[::1]:8080", "[::1]:8080", true),
        ] {
            assert!(
                open.write_origin_allowed(origin, Some(host), &listed),
                "{origin}"
            );
            assert_eq!(
                tls.write_origin_allowed(origin, Some(host), &listed),
                with_tls,
                "{origin}"
            );
        }
        // The exact-origin rule still holds.
        assert!(!tls.write_origin_allowed("https://evil.example", Some("ui.internal"), &listed));
    }

    #[test]
    fn a_blank_or_loopback_entry_names_no_proxy() {
        for entry in ["", "  ", "localhost", "127.0.0.1:8080", "[::1]", ":443"] {
            assert!(!names_another_host(entry), "{entry:?}");
        }
        for entry in ["rocky.example.test", "10.0.0.5:8443", "[fd00::1]"] {
            assert!(names_another_host(entry), "{entry:?}");
        }
    }

    #[test]
    fn host_without_port_keeps_ipv6_brackets_and_bare_literals() {
        assert_eq!(host_without_port("127.0.0.1:8080"), "127.0.0.1");
        assert_eq!(host_without_port("localhost"), "localhost");
        assert_eq!(host_without_port("[::1]:8080"), "[::1]");
        assert_eq!(host_without_port("[::1]"), "[::1]");
        assert_eq!(host_without_port("::1"), "::1");
        assert_eq!(host_without_port("ui.internal:443"), "ui.internal");
    }

    #[test]
    fn loopback_names_the_bind_host_and_allowed_hosts_pass_everything_else_fails() {
        let ui = config("127.0.0.1", &["ui.internal"]);
        for ok in [
            "localhost",
            "LOCALHOST:8080",
            "127.0.0.1:8080",
            "[::1]:8080",
            "ui.internal",
            "ui.internal:8443",
        ] {
            assert!(ui.host_allowed(ok), "{ok}");
        }
        for bad in [
            "evil.example",
            "evil.example:8080",
            "",
            "127.0.0.1.evil.example",
        ] {
            assert!(!ui.host_allowed(bad), "{bad}");
        }
        // A named bind host is accepted without being listed.
        assert!(config("rocky.internal", &[]).host_allowed("rocky.internal:8080"));
    }

    /// The address `serve --ui` advertises for a non-loopback IPv6 bind is one
    /// the same server must accept (#1993). The browser brackets the literal
    /// because the URL does; `--host` and `--allowed-host` carry it bare.
    #[test]
    fn a_non_loopback_ipv6_bind_accepts_the_bracketed_host_it_advertises() {
        let ui = config("fd00::1", &[]);
        for ok in ["[fd00::1]:8080", "[fd00::1]", "fd00::1", "[FD00::1]:8080"] {
            assert!(ui.host_allowed(ok), "{ok}");
        }
        // Still bounded: a different address, and a malformed authority whose
        // brackets never closed, are refused.
        for bad in ["[fd00::2]:8080", "fd00::2", "[fd00::1", "fd00::1]"] {
            assert!(!ui.host_allowed(bad), "{bad}");
        }
        // `--allowed-host` has the same two spellings as `--host`.
        assert!(config("127.0.0.1", &["fd00::5"]).host_allowed("[fd00::5]:8080"));
        assert!(config("127.0.0.1", &["[fd00::5]"]).host_allowed("fd00::5"));
        // The loopback literal keeps passing by name, bracketed or not.
        assert!(ui.host_allowed("[::1]:8080"));
        assert!(ui.host_allowed("::1"));
    }

    /// What stripping the brackets does NOT do: let one host stand in for
    /// another.
    ///
    /// `host_key` is applied to both sides, so the only pairs it newly makes
    /// equal are a host and its own bracketed spelling — never two different
    /// hosts. That is the whole widening, stated as a test: an unrelated name
    /// is refused in every spelling, and a bracketed name matches only the
    /// same name. Written because a guard that gets more permissive needs its
    /// new permissiveness bounded, not just its new acceptance demonstrated.
    /// Brackets are removed only around a real IPv6 literal, so a bracketed
    /// authority can never reduce to a trusted name.
    ///
    /// The first version of this fix failed exactly here, and the cases below
    /// are the ones that caught it. `host_without_port` truncates at the first
    /// `]`, so `[rocky.internal]evil` became `[rocky.internal]`, then
    /// `rocky.internal`, and matched the bind host. Every input in this test
    /// was refused before #1993 and must stay refused.
    #[test]
    fn a_bracketed_authority_never_reduces_to_a_trusted_host() {
        let ui = config("rocky.internal", &["ui.internal"]);
        for bad in [
            "evil.example",
            "[evil.example]",
            "[evil.example]:8080",
            "[rocky.internal.evil.example]",
            // Bracketing a name is not a spelling of that name.
            "[rocky.internal]",
            "[ui.internal]:8443",
            // Text after the closing bracket: the class the truncating helper hid.
            "[rocky.internal]evil",
            "[ui.internal]evil",
            "[rocky.internal]:notaport",
            "[rocky.internal]:",
            "[]",
            "[",
            "]",
            "[]:8080",
            "[[rocky.internal]]",
        ] {
            assert!(!ui.host_allowed(bad), "{bad}");
        }

        // Loopback is reached only through a well-formed bracketed literal.
        let lo = config("127.0.0.1", &[]);
        assert!(lo.host_allowed("[::1]:8080"));
        assert!(lo.host_allowed("::1"));
        for bad in [
            "[localhost]x",
            "[127.0.0.1]x",
            "[127.0.0.1]",
            "[localhost]",
            // Accepted before this fix by the old `"[::1]"` arm, and still
            // wrong: everything after the bracket was being discarded.
            "[::1]extra",
            "[::1]:80x",
        ] {
            assert!(!lo.host_allowed(bad), "{bad}");
        }

        // A zone id is not a bare IPv6 literal, so it is refused rather than
        // trusted — the behaviour before #1993.
        assert!(!config("fe80::1", &[]).host_allowed("[fe80::1%25eth0]"));

        // An empty authority is refused whether or not brackets produced it.
        assert!(!config("", &[]).host_allowed("[]"));
        assert!(!config("", &[]).host_allowed(""));
    }

    /// The Origin gate runs through `host_allowed`, so it inherits whatever
    /// that accepts. The widening reached `origin_allowed` too, and a fix
    /// proved only at the Host sink would leave this one open.
    #[test]
    fn a_malformed_bracketed_origin_is_refused() {
        let ui = config("fd00::1", &[]);
        assert!(ui.origin_allowed("http://[fd00::1]:8080", &[]));
        for bad in [
            "http://[fd00::1]evil",
            "https://[fd00::1]evil",
            "http://[rocky.internal]evil",
            "http://[localhost]x",
            "http://[::1]extra",
        ] {
            assert!(!ui.origin_allowed(bad, &[]), "{bad}");
        }
    }

    #[test]
    fn origins_pass_by_exact_allowlist_or_by_an_allowed_host() {
        let ui = config("127.0.0.1", &["ui.internal"]);
        let allowed = vec!["https://app.example".to_string()];
        for ok in [
            "http://127.0.0.1:8080",
            "http://localhost:5173",
            "https://ui.internal",
            "https://app.example",
            "HTTPS://APP.EXAMPLE",
        ] {
            assert!(ui.origin_allowed(ok, &allowed), "{ok}");
        }
        for bad in [
            "http://evil.example",
            "null",
            "",
            "ftp://127.0.0.1",
            "127.0.0.1:8080",
            "http://127.0.0.1:8080/path",
            "https://app.example.evil",
        ] {
            assert!(!ui.origin_allowed(bad, &allowed), "{bad}");
        }
    }

    #[test]
    fn content_types_follow_the_extension_and_never_sniff() {
        assert_eq!(content_type_for("index.html"), "text/html; charset=utf-8");
        assert_eq!(
            content_type_for("assets/index-abc.js"),
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            content_type_for("assets/index-abc.css"),
            "text/css; charset=utf-8"
        );
        assert_eq!(content_type_for("assets/a.woff2"), "font/woff2");
        assert_eq!(content_type_for("weird.bin"), "application/octet-stream");
    }
}
