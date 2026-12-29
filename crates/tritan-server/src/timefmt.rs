//! Time helpers: RFC 3339 timestamps and durations, in database units.

/// Days since 1970-01-01 of a proleptic Gregorian date (Hinnant's algorithm).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// (year, month, day) of a day number.
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (
        if m <= 2 {
            yoe + era * 400 + 1
        } else {
            yoe + era * 400
        },
        m,
        d,
    )
}

fn num(s: &str, digits: usize) -> Option<i64> {
    (s.len() == digits && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

/// Parses `YYYY-MM-DD`, optionally followed by `T` or a space, `HH:MM[:SS[.fraction]]` and
/// `Z` or `±HH:MM` (no offset = UTC), into units of `1/per_second` s since the epoch.
pub fn parse_rfc3339(s: &str, per_second: i64) -> Option<i64> {
    let s = s.trim();
    let date = s.get(..10)?;
    let (y, m, d) = (
        num(date.get(..4)?, 4)?,
        num(date.get(5..7)?, 2)?,
        num(date.get(8..10)?, 2)?,
    );
    if date.as_bytes()[4] != b'-' || date.as_bytes()[7] != b'-' {
        return None;
    }
    let dim = [
        31,
        28 + i64::from(y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)),
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if !(1..=12).contains(&m) || d < 1 || d > dim[(m - 1) as usize] {
        return None;
    }
    let mut rest = &s[10..];
    let (mut secs, mut frac_units) = (0i64, 0i64);
    if let Some(r) = rest
        .strip_prefix('T')
        .or_else(|| rest.strip_prefix('t'))
        .or_else(|| rest.strip_prefix(' '))
    {
        let (hh, mm) = (num(r.get(..2)?, 2)?, num(r.get(3..5)?, 2)?);
        if r.as_bytes()[2] != b':' || hh > 23 || mm > 59 {
            return None;
        }
        secs = hh * 3600 + mm * 60;
        rest = &r[5..];
        if let Some(r) = rest.strip_prefix(':') {
            let ss = num(r.get(..2)?, 2)?;
            if ss > 60 {
                return None;
            }
            secs += ss.min(59);
            rest = &r[2..];
            if let Some(r) = rest.strip_prefix('.') {
                let n = r.bytes().take_while(u8::is_ascii_digit).count();
                if n == 0 {
                    return None;
                }
                // Fraction in units, truncated past the precision.
                let digits = &r[..n];
                let mut scale = per_second;
                for b in digits.bytes() {
                    scale /= 10;
                    if scale == 0 {
                        break;
                    }
                    frac_units += i64::from(b - b'0') * scale;
                }
                rest = &r[n..];
            }
        }
        let offset = match rest {
            "" | "Z" | "z" => 0,
            o if o.len() == 6 && (o.starts_with('+') || o.starts_with('-')) && &o[3..4] == ":" => {
                let v = num(&o[1..3], 2)? * 3600 + num(&o[4..6], 2)? * 60;
                if o.starts_with('+') { v } else { -v }
            }
            _ => return None,
        };
        secs -= offset;
    } else if !rest.is_empty() {
        return None;
    }
    let total = i128::from(days_from_civil(y, m, d) * 86_400 + secs) * i128::from(per_second)
        + i128::from(frac_units);
    i64::try_from(total).ok()
}

/// Formats a timestamp as RFC 3339 UTC, with as many fraction digits as the precision has.
pub fn format_rfc3339(ts: i64, per_second: i64) -> String {
    let secs = ts.div_euclid(per_second);
    let frac = ts.rem_euclid(per_second);
    let (days, sod) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let (y, m, d) = civil_from_days(days);
    let mut out = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        sod / 3600,
        sod / 60 % 60,
        sod % 60
    );
    let digits = match per_second {
        1 => 0,
        1_000 => 3,
        1_000_000 => 6,
        _ => 9,
    };
    if digits > 0 {
        out.push_str(&format!(".{frac:0digits$}"));
    }
    out.push('Z');
    out
}

/// Parses a duration: a sequence of `<number><unit>` (spaces allowed, numbers may have a
/// fraction), units `ns`, `us`/`µs`, `ms`, `s`/`sec`/`second(s)`, `m`/`min`/`minute(s)`,
/// `h`/`hour(s)`, `d`/`day(s)`, `w`/`week(s)`, `y`/`year(s)` (365 days). Returns nanoseconds.
pub fn parse_duration(s: &str) -> Option<i128> {
    let mut rest = s.trim();
    if rest.is_empty() {
        return None;
    }
    let mut total = 0f64;
    while !rest.is_empty() {
        let n = rest
            .bytes()
            .take_while(|b| b.is_ascii_digit() || *b == b'.')
            .count();
        if n == 0 {
            return None;
        }
        let v: f64 = rest[..n].parse().ok()?;
        rest = rest[n..].trim_start();
        let u = rest
            .char_indices()
            .find(|(_, c)| !c.is_alphabetic())
            .map_or(rest.len(), |(i, _)| i);
        let unit = &rest[..u];
        rest = rest[u..].trim_start().trim_start_matches(',').trim_start();
        let ns = match unit.to_ascii_lowercase().as_str() {
            "ns" | "nanosecond" | "nanoseconds" => 1e0,
            "us" | "µs" | "microsecond" | "microseconds" => 1e3,
            "ms" | "millisecond" | "milliseconds" => 1e6,
            "s" | "sec" | "secs" | "second" | "seconds" => 1e9,
            "m" | "min" | "mins" | "minute" | "minutes" => 60e9,
            "h" | "hr" | "hrs" | "hour" | "hours" => 3600e9,
            "d" | "day" | "days" => 86_400e9,
            "w" | "week" | "weeks" => 604_800e9,
            "y" | "year" | "years" => 31_536_000e9,
            _ => return None,
        };
        total += v * ns;
    }
    (total.is_finite() && total < 1e30).then_some(total as i128)
}

/// Nanoseconds to database units (rounded down, at least 0).
pub fn ns_to_units(ns: i128, per_second: i64) -> i64 {
    let u = ns * i128::from(per_second) / 1_000_000_000;
    i64::try_from(u).unwrap_or(if u < 0 { i64::MIN } else { i64::MAX })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_round_trip() {
        let ms = 1_000;
        assert_eq!(parse_rfc3339("1970-01-01T00:00:00Z", ms), Some(0));
        assert_eq!(parse_rfc3339("2026-12-28", ms), Some(20_815 * 86_400_000));
        assert_eq!(
            parse_rfc3339("2026-12-28T01:02:03.456Z", ms),
            Some(20_815 * 86_400_000 + 3_723_456)
        );
        assert_eq!(
            parse_rfc3339("2026-12-28 01:02:03.4567", ms),
            Some(20_815 * 86_400_000 + 3_723_456)
        );
        assert_eq!(
            parse_rfc3339("2026-12-28T02:02:03+01:00", 1),
            Some(20_815 * 86_400 + 3_723)
        );
        assert_eq!(parse_rfc3339("1969-12-31T23:59:59Z", 1), Some(-1));
        assert_eq!(
            parse_rfc3339("2024-02-29T00:00:00Z", 1),
            Some(19_782 * 86_400)
        );
        for bad in [
            "2023-02-29",
            "2026-13-01",
            "2026-12-28T25:00",
            "2026-12-28X",
            "26-12-28",
            "2026-12-28T01:02:03.Z",
            "2026-12-28T01:02+0100",
        ] {
            assert_eq!(parse_rfc3339(bad, ms), None, "{bad}");
        }
        for ts in [0, -1, 1_767_225_600_123, -86_400_001, 253_402_300_799_999] {
            assert_eq!(parse_rfc3339(&format_rfc3339(ts, ms), ms), Some(ts));
        }
        assert_eq!(
            format_rfc3339(1_767_225_600_123, ms),
            "2026-01-01T00:00:00.123Z"
        );
        assert_eq!(
            format_rfc3339(5, 1_000_000_000),
            "1970-01-01T00:00:00.000000005Z"
        );
        assert_eq!(format_rfc3339(-1, 1), "1969-12-31T23:59:59Z");
    }

    #[test]
    fn durations() {
        assert_eq!(parse_duration("5m"), Some(300_000_000_000));
        assert_eq!(parse_duration("1h30m"), Some(5_400_000_000_000));
        assert_eq!(parse_duration("1 hour"), Some(3_600_000_000_000));
        assert_eq!(
            parse_duration("2 days 3 hours"),
            Some((2 * 86_400 + 3 * 3600) * 1_000_000_000)
        );
        assert_eq!(parse_duration("1.5s"), Some(1_500_000_000));
        assert_eq!(parse_duration("250ms"), Some(250_000_000));
        for bad in ["", "5", "m", "5 parsecs", "-5m"] {
            assert_eq!(parse_duration(bad), None, "{bad}");
        }
    }
}
