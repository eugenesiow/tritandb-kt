//! Time arithmetic: UTC day partitions, hour buckets and partition directory names.

use crate::{Error, Precision, Result};

/// Supported days: 0000-01-01 ..= 9999-12-31, so directory names are always `YYYY-MM-DD`.
const MIN_DAY: i64 = -719_528;
const MAX_DAY: i64 = 2_932_896;

/// UTC day (days since 1970-01-01) of timestamp `ts`, or an error outside years 0..=9999.
pub(crate) fn day_of(ts: i64, precision: Precision) -> Result<i32> {
    let day = ts.div_euclid(86_400 * precision.per_second());
    if (MIN_DAY..=MAX_DAY).contains(&day) {
        Ok(day as i32)
    } else {
        Err(Error::Invalid(format!(
            "timestamp {ts} is outside years 0..=9999"
        )))
    }
}

/// Hour bucket of `ts` (hours since the epoch).
pub(crate) fn hour_of(ts: i64, precision: Precision) -> i64 {
    ts.div_euclid(3600 * precision.per_second())
}

/// First timestamp of hour bucket `hour + 1`.
pub(crate) fn hour_end(hour: i64, precision: Precision) -> i64 {
    hour.saturating_add(1)
        .saturating_mul(3600 * precision.per_second())
}

/// `YYYY-MM-DD` of a UTC day (Howard Hinnant's `civil_from_days`).
pub(crate) fn dir_name(day: i32) -> String {
    let z = i64::from(day) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn days_and_names() {
        let ms = Precision::Millis;
        assert_eq!(day_of(0, ms).unwrap(), 0);
        assert_eq!(day_of(-1, ms).unwrap(), -1);
        assert_eq!(dir_name(0), "1970-01-01");
        assert_eq!(dir_name(-1), "1969-12-31");
        assert_eq!(dir_name(20_815), "2026-12-28");
        assert_eq!(dir_name(11_016), "2000-02-29");
        assert_eq!(dir_name(MIN_DAY as i32), "0000-01-01");
        assert_eq!(dir_name(MAX_DAY as i32), "9999-12-31");
        assert!(day_of(i64::MAX, ms).is_err());
        assert!(day_of(i64::MIN, Precision::Nanos).is_ok()); // 1677 fits
        assert_eq!(hour_of(3_599_999, ms), 0);
        assert_eq!(hour_of(-1, ms), -1);
        assert_eq!(hour_end(0, ms), 3_600_000);
    }
}
