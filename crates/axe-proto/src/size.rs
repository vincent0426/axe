//! Byte sizes as axed and axectl take them on the command line: a plain
//! byte count, or a number with a binary unit (`KiB`, `MiB`, `GiB`; `K`,
//! `M`, `G` are accepted as the same). Here because both depend on this
//! crate.

pub fn parse(s: &str) -> Result<u64, String> {
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, unit) = s.split_at(split);
    let n: u64 = digits.parse().map_err(|_| format!("invalid size {s:?}: expected a number like 4096 or 64MiB"))?;
    let shift = match unit.trim() {
        "" | "B" => 0,
        "K" | "KiB" => 10,
        "M" | "MiB" => 20,
        "G" | "GiB" => 30,
        _ => return Err(format!("invalid size {s:?}: units are B, KiB, MiB and GiB")),
    };
    n.checked_mul(1 << shift).ok_or_else(|| format!("size {s:?} is too large"))
}

pub fn parse_usize(s: &str) -> Result<usize, String> {
    usize::try_from(parse(s)?).map_err(|_| format!("size {s:?} is too large"))
}

#[cfg(test)]
mod tests {
    #[test]
    fn sizes() {
        for (s, want) in [("0", 0), ("4096", 4096), ("1KiB", 1024), ("64MiB", 64 << 20), ("1G", 1 << 30), ("8B", 8)] {
            assert_eq!(super::parse(s), Ok(want), "{s}");
        }
        for s in ["", "MiB", "1.5MiB", "1MB", "-1", "99999999999GiB"] {
            assert!(super::parse(s).is_err(), "{s} should be refused");
        }
    }
}
