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
    let since = clamp(t).duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = since.as_secs();
    let (year, month, day) = civil(secs / 86_400);
    let (h, m, s) = (secs / 3600 % 24, secs / 60 % 60, secs % 60);
    let mut out = format!("{year:04}-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}");
    let nanos = since.subsec_nanos();
    if nanos > 0 {
        out += format!(".{nanos:09}").trim_end_matches('0');
    }
    out + "Z"
}

/// The proleptic Gregorian date `days` after 1970-01-01, by Howard
/// Hinnant's `civil_from_days`.
fn civil(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let (era, doe) = (z / 146_097, z % 146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + u64::from(month <= 2), month, day)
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

    proptest::proptest! {
        /// The date and time agree with httpdate's formatter everywhere in
        /// the range.
        #[test]
        fn agrees_with_http_dates(secs in 0..=253_402_300_799u64, nanos in 0..1_000_000_000u32) {
            let t = UNIX_EPOCH + Duration::new(secs, nanos);
            // "Fri, 31 Dec 9999 23:59:59 GMT"
            let http = httpdate::fmt_http_date(t);
            let f: Vec<&str> = http.split([' ', ',']).filter(|f| !f.is_empty()).collect();
            let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
            let month = months.iter().position(|m| *m == f[2]).unwrap() + 1;
            let want = format!("{}-{month:02}-{}T{}", f[3], f[1], f[4]);
            let got = rfc3339(t);
            proptest::prop_assert_eq!(&got[..19], want.as_str());
        }
    }
}
