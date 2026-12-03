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
    let out_of_range = || format!("duration {s:?} out of range");
    // In whole nanoseconds, as Go does: floating point would lose the last
    // digits of a long duration.
    let mut total: u128 = 0;
    let mut rest = body;
    while !rest.is_empty() {
        let number_len = rest.find(|c: char| !(c.is_ascii_digit() || c == '.')).ok_or_else(bad)?;
        let (number, tail) = rest.split_at(number_len);
        let (whole, frac) = number.split_once('.').unwrap_or((number, ""));
        if whole.is_empty() && frac.is_empty() || frac.contains('.') {
            return Err(bad());
        }
        let unit_len = tail.find(|c: char| c.is_ascii_digit() || c == '.').unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_len);
        let nanos_per_unit: u128 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return Err(bad()),
        };
        let whole: u128 = if whole.is_empty() { 0 } else { whole.parse().map_err(|_| out_of_range())? };
        // Digits past the 25th are worth far less than a nanosecond.
        let frac = &frac[..frac.len().min(25)];
        let frac_nanos = match frac {
            "" => 0,
            f => f.parse::<u128>().map_err(|_| bad())? * nanos_per_unit / 10u128.pow(f.len() as u32),
        };
        total = whole
            .checked_mul(nanos_per_unit)
            .and_then(|n| n.checked_add(frac_nanos))
            .and_then(|n| n.checked_add(total))
            .ok_or_else(out_of_range)?;
        rest = tail;
    }
    // Go's limit: an int64 of nanoseconds, about 292 years.
    if total > i64::MAX as u128 {
        return Err(out_of_range());
    }
    Ok(Duration::from_nanos(total as u64))
}

/// Formats a duration in the same syntax, largest units first: `1h30m`,
/// `2.5s`, `0s`. Fractions of a second are exact and trimmed.
pub fn format(d: Duration) -> String {
    let secs = d.as_secs();
    let (h, m, s, nanos) = (secs / 3600, secs / 60 % 60, secs % 60, d.subsec_nanos());
    let mut out = String::new();
    if h > 0 {
        out += &format!("{h}h");
    }
    if m > 0 {
        out += &format!("{m}m");
    }
    if s > 0 || nanos > 0 || out.is_empty() {
        out += &s.to_string();
        if nanos > 0 {
            out += format!(".{nanos:09}").trim_end_matches('0');
        }
        out += "s";
    }
    out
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

    proptest::proptest! {
        /// Seconds with all nine fractional digits, and plain nanoseconds,
        /// parse to exactly that many nanoseconds.
        #[test]
        fn parses_to_the_nanosecond(secs in 0..9_223_372_035u64, nanos in 0..1_000_000_000u32) {
            proptest::prop_assert_eq!(super::parse(&format!("{secs}.{nanos:09}s")), Ok(Duration::new(secs, nanos)));
            let total = Duration::new(secs, nanos).as_nanos();
            proptest::prop_assert_eq!(super::parse(&format!("{total}ns")).map(|d| d.as_nanos()), Ok(total));
        }

        /// Whatever axed prints as a duration, it reads back the same.
        #[test]
        fn formats_what_it_parses(nanos in 0..=i64::MAX as u64) {
            let d = Duration::from_nanos(nanos);
            proptest::prop_assert_eq!(super::parse(&super::format(d)), Ok(d));
        }
    }

    #[test]
    fn formats_largest_units_first() {
        let cases = [
            (Duration::ZERO, "0s"),
            (Duration::from_millis(250), "0.25s"),
            (Duration::from_secs(90), "1m30s"),
            (Duration::from_secs(5400), "1h30m"),
            (Duration::new(3601, 1), "1h1.000000001s"),
        ];
        for (d, want) in cases {
            assert_eq!(super::format(d), want, "{d:?}");
        }
    }
}
