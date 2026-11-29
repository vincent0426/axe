use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Clamps `t` to the range the RFC 3339 and HTTP date formatters accept
/// (1970 through 9999); they panic outside it, and file times are set by
/// sandboxed code.
pub fn clamp(t: SystemTime) -> SystemTime {
    let max = UNIX_EPOCH + Duration::from_secs(253_402_300_799);
    t.clamp(UNIX_EPOCH, max)
}

/// RFC 3339 in UTC with trailing fractional zeros trimmed, matching Go's
/// `time.RFC3339Nano`.
pub fn rfc3339(t: SystemTime) -> String {
    let full = humantime::format_rfc3339_nanos(clamp(t)).to_string();
    let Some((head, frac)) = full.trim_end_matches('Z').split_once('.') else { return full };
    let frac = frac.trim_end_matches('0');
    if frac.is_empty() { format!("{head}Z") } else { format!("{head}.{frac}Z") }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trims_fraction_like_go() {
        assert_eq!(rfc3339(UNIX_EPOCH + Duration::from_secs(1_700_000_000)), "2023-11-14T22:13:20Z");
        assert_eq!(rfc3339(UNIX_EPOCH + Duration::new(1_700_000_000, 120_000_000)), "2023-11-14T22:13:20.12Z");
        assert_eq!(rfc3339(UNIX_EPOCH + Duration::new(1_700_000_000, 1)), "2023-11-14T22:13:20.000000001Z");
    }

    #[test]
    fn clamps_times_outside_the_formattable_range() {
        assert_eq!(rfc3339(UNIX_EPOCH - Duration::from_secs(1)), "1970-01-01T00:00:00Z");
        let far = UNIX_EPOCH + Duration::from_secs(253_402_300_800);
        assert_eq!(rfc3339(far), "9999-12-31T23:59:59Z");
        assert_eq!(httpdate::fmt_http_date(clamp(far)), "Fri, 31 Dec 9999 23:59:59 GMT");
    }
}
