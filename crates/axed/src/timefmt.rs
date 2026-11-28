use std::time::SystemTime;

/// RFC 3339 in UTC with trailing fractional zeros trimmed, matching Go's
/// `time.RFC3339Nano`.
pub fn rfc3339(t: SystemTime) -> String {
    let full = humantime::format_rfc3339_nanos(t).to_string();
    let Some((head, frac)) = full.trim_end_matches('Z').split_once('.') else { return full };
    let frac = frac.trim_end_matches('0');
    if frac.is_empty() { format!("{head}Z") } else { format!("{head}.{frac}Z") }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn trims_fraction_like_go() {
        assert_eq!(rfc3339(UNIX_EPOCH + Duration::from_secs(1_700_000_000)), "2023-11-14T22:13:20Z");
        assert_eq!(rfc3339(UNIX_EPOCH + Duration::new(1_700_000_000, 120_000_000)), "2023-11-14T22:13:20.12Z");
        assert_eq!(rfc3339(UNIX_EPOCH + Duration::new(1_700_000_000, 1)), "2023-11-14T22:13:20.000000001Z");
    }
}
