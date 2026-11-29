//! sandboxd's command line, as Go's `flag` package and controller-runtime's
//! zap options parse it, so a pod spec written for sandboxd starts axed
//! unchanged.

use std::ffi::OsString;
use std::net::{IpAddr, Ipv4Addr, ToSocketAddrs};
use std::time::Duration;

/// Go accepts `-name` as well as `--name`. Rewrites single-dash long flags
/// to the double-dash form clap expects, stopping at `--` like Go does.
pub fn normalize(args: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
    let mut done = false;
    args.into_iter()
        .enumerate()
        .map(|(i, arg)| {
            if i == 0 || done {
                return arg;
            }
            let Some(s) = arg.to_str() else { return arg };
            if s == "--" {
                done = true;
                return arg;
            }
            match s.strip_prefix('-') {
                Some(rest) if !rest.starts_with('-') && rest.len() > 1 => format!("--{rest}").into(),
                _ => arg,
            }
        })
        .collect()
}

/// A duration in Go's `time.ParseDuration` syntax: `0`, or decimal numbers
/// each followed by `ns`, `us`, `µs`, `ms`, `s`, `m` or `h`, as in `1h30m`
/// or `1.5s`. Negative durations are refused, since no sandboxd flag gives
/// them a meaning.
pub fn duration(s: &str) -> Result<Duration, String> {
    let bad = || format!("invalid duration {s:?}");
    let body = s.strip_prefix('+').unwrap_or(s);
    if body.starts_with('-') {
        return Err(format!("negative duration {s:?}"));
    }
    if body == "0" {
        return Ok(Duration::ZERO);
    }
    if body.is_empty() {
        return Err(bad());
    }
    let mut total = 0f64;
    let mut rest = body;
    while !rest.is_empty() {
        let number_len = rest.find(|c: char| !(c.is_ascii_digit() || c == '.')).ok_or_else(bad)?;
        let (number, tail) = rest.split_at(number_len);
        if number.is_empty() || number == "." || number.matches('.').count() > 1 {
            return Err(bad());
        }
        let unit_len = tail.find(|c: char| c.is_ascii_digit() || c == '.').unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_len);
        let nanos_per_unit = match unit {
            "ns" => 1.0,
            "us" | "µs" | "μs" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 60e9,
            "h" => 3600e9,
            _ => return Err(bad()),
        };
        total += number.parse::<f64>().map_err(|_| bad())? * nanos_per_unit;
        rest = tail;
    }
    // Go's limit: an int64 of nanoseconds, about 292 years.
    if total > i64::MAX as f64 {
        return Err(format!("duration {s:?} out of range"));
    }
    Ok(Duration::from_nanos(total as u64))
}

/// `--listen-host`: an address, a hostname such as `localhost`, or empty
/// for every interface, which is what `net.Listen` does with each.
pub fn listen_host(s: &str) -> Result<IpAddr, String> {
    if s.is_empty() {
        return Ok(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    }
    if let Ok(ip) = s.trim_start_matches('[').trim_end_matches(']').parse() {
        return Ok(ip);
    }
    (s, 0)
        .to_socket_addrs()
        .map_err(|e| format!("resolve {s:?}: {e}"))?
        .next()
        .map(|a| a.ip())
        .ok_or_else(|| format!("{s:?} resolves to no address"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ZapEncoder {
    Json,
    Console,
}

/// `--zap-log-level`: a name, or a positive verbosity where higher numbers
/// log more.
pub fn zap_level(s: &str) -> Result<tracing::Level, String> {
    Ok(match s {
        "debug" => tracing::Level::DEBUG,
        "info" => tracing::Level::INFO,
        "warn" => tracing::Level::WARN,
        "error" | "dpanic" | "panic" | "fatal" => tracing::Level::ERROR,
        n => match n.parse::<u8>() {
            Ok(0) => tracing::Level::INFO,
            Ok(1) => tracing::Level::DEBUG,
            Ok(_) => tracing::Level::TRACE,
            Err(_) => return Err(format!("invalid log level {s:?}")),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_durations() {
        let ok = [
            ("0", Duration::ZERO),
            ("10s", Duration::from_secs(10)),
            ("1.5s", Duration::from_millis(1500)),
            ("1h30m", Duration::from_secs(5400)),
            ("250ms", Duration::from_millis(250)),
            ("2us", Duration::from_micros(2)),
            ("3µs", Duration::from_micros(3)),
            (".5m", Duration::from_secs(30)),
        ];
        for (s, want) in ok {
            assert_eq!(duration(s), Ok(want), "{s}");
        }
        for s in ["", "5", "1x", "-1s", "1..5s", ".s", "s", "1h3"] {
            assert!(duration(s).is_err(), "{s} should be refused");
        }
    }

    #[test]
    fn single_dash_long_flags_become_double_dash() {
        let got =
            normalize(["axed", "-root-dir=/w", "-V", "--grpc-port", "1", "-zap-devel", "--", "-x"].map(OsString::from));
        let want = ["axed", "--root-dir=/w", "-V", "--grpc-port", "1", "--zap-devel", "--", "-x"];
        assert_eq!(got, want.map(OsString::from));
    }
}
