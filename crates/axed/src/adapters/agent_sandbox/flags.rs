//! sandboxd's command line, as Go's `flag` package and controller-runtime's
//! zap options parse it, so a pod spec written for sandboxd starts axed
//! unchanged.

use std::ffi::OsString;
use std::net::{IpAddr, Ipv4Addr, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use axe_proto::size;

use super::Settings;
use super::process::{ExecutionPolicy, Numbers};

/// The flags only the Agent Sandbox protocol uses, flattened into axed's
/// command line under sandboxd's names.
#[derive(Debug, clap::Args)]
#[command(next_help_heading = "Agent Sandbox (sandboxd)")]
#[group(skip)]
pub struct Args {
    /// Port for the filesystem and runtime REST API. 0 lets the kernel pick.
    #[arg(long, default_value_t = 8080)]
    pub rest_port: u16,
    /// Only environment variables with this prefix appear on /v1/metadata.
    #[arg(long, default_value = "SANDBOX_")]
    metadata_env_prefix: String,
    /// Close REST connections that wait this long for a request, have
    /// writes stuck this long, or stall an upload this long.
    #[arg(long, default_value = "60s", value_parser = duration)]
    http_idle_timeout: Duration,
    /// Largest stdout/stderr chunk read from a process. 0 selects 64 KiB.
    #[arg(long, value_name = "SIZE", default_value = "0", value_parser = size::parse_usize)]
    stream_chunk_size: usize,
    #[arg(long, default_value = "0s", value_parser = duration)]
    execute_default_time_limit: Duration,
    #[arg(long, default_value = "0s", value_parser = duration)]
    execute_max_time_limit: Duration,
    #[arg(long, value_name = "SIZE", default_value = "0", value_parser = size::parse)]
    execute_default_stdout_limit_bytes: u64,
    #[arg(long, value_name = "SIZE", default_value = "0", value_parser = size::parse)]
    execute_max_stdout_limit_bytes: u64,
    #[arg(long, value_name = "SIZE", default_value = "0", value_parser = size::parse)]
    execute_default_stderr_limit_bytes: u64,
    #[arg(long, value_name = "SIZE", default_value = "0", value_parser = size::parse)]
    execute_max_stderr_limit_bytes: u64,
    /// sandboxd's development logging: text output at debug level.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value_t = false, value_parser = clap::builder::BoolishValueParser::new())]
    zap_devel: bool,
    #[arg(long, value_enum)]
    zap_encoder: Option<ZapEncoder>,
    /// debug, info, warn, error, or a verbosity number (higher logs more).
    #[arg(long, value_parser = zap_level)]
    zap_log_level: Option<tracing::Level>,
    /// Accepted for sandboxd compatibility; has no effect.
    #[arg(long = "zap-stacktrace-level", hide = true, value_parser = ["debug", "info", "warn", "error", "dpanic", "panic", "fatal"])]
    _zap_stacktrace_level: Option<String>,
    /// Accepted for sandboxd compatibility; has no effect.
    #[arg(long = "zap-time-encoding", hide = true, value_parser = ["epoch", "millis", "nano", "iso8601", "rfc3339", "rfc3339nano"])]
    _zap_time_encoding: Option<String>,
}

impl Args {
    /// The protocol's settings, confined to the lenient `root`.
    pub fn settings(&self, root: Arc<axe::fs::Root>) -> Result<Settings, String> {
        let nonzero = |d: Duration| (!d.is_zero()).then_some(d);
        let policy = ExecutionPolicy {
            default_time_limit: nonzero(self.execute_default_time_limit),
            max_time_limit: nonzero(self.execute_max_time_limit),
            default_stdout: self.execute_default_stdout_limit_bytes,
            max_stdout: self.execute_max_stdout_limit_bytes,
            default_stderr: self.execute_default_stderr_limit_bytes,
            max_stderr: self.execute_max_stderr_limit_bytes,
        };
        policy.validate()?;
        Ok(Settings {
            root,
            processes: Numbers::default(),
            policy,
            // sandboxd falls back to the default for an empty prefix.
            metadata_env_prefix: match self.metadata_env_prefix.as_str() {
                "" => "SANDBOX_".into(),
                p => p.into(),
            },
            idle_timeout: self.idle_timeout(),
        })
    }

    /// `--http-idle-timeout`, where 0 means no limit.
    pub fn idle_timeout(&self) -> Option<Duration> {
        (!self.http_idle_timeout.is_zero()).then_some(self.http_idle_timeout)
    }

    /// The largest read from a process's output.
    pub fn chunk_size(&self) -> usize {
        if self.stream_chunk_size == 0 { 64 << 10 } else { self.stream_chunk_size }
    }

    /// The log level the zap flags ask for, if any.
    pub fn log_level(&self) -> Option<tracing::Level> {
        self.zap_log_level.or(self.zap_devel.then_some(tracing::Level::DEBUG))
    }

    /// Whether the zap flags ask for text logs rather than JSON.
    pub fn text_logs(&self) -> bool {
        matches!((self.zap_encoder, self.zap_devel), (Some(ZapEncoder::Console), _) | (None, true))
    }
}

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
                // A negative number is a value, as in `-child-oom-score-adj -100`.
                Some(rest) if !rest.starts_with('-') && rest.len() > 1 && rest.parse::<f64>().is_err() => {
                    format!("--{rest}").into()
                }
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

    #[test]
    fn negative_numbers_stay_values() {
        let got = normalize(["axed", "-child-oom-score-adj", "-100", "-1.5"].map(OsString::from));
        assert_eq!(got, ["axed", "--child-oom-score-adj", "-100", "-1.5"].map(OsString::from));
    }
}
