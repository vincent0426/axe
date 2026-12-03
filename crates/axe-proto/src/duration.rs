//! Durations as axed and axectl take them on the command line, in the
//! syntax of Go's `time.ParseDuration` that sandboxd's flags use. Here
//! because both depend on this crate.

use std::time::Duration;

/// Parses a duration in Go's `time.ParseDuration` syntax: `0`, or decimal
/// numbers each followed by `ns`, `us`, `µs`, `ms`, `s`, `m` or `h`, as in
/// `1h30m` or `1.5s`. Negative durations are refused, since no sandboxd flag gives
/// them a meaning.
pub fn parse(s: &str) -> Result<Duration, String> {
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[test]
    fn go_syntax() {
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
            assert_eq!(super::parse(s), Ok(want), "{s}");
        }
        for s in ["", "5", "1x", "-1s", "1..5s", ".s", "s", "1h3"] {
            assert!(super::parse(s).is_err(), "{s} should be refused");
        }
    }
}
