//! Spark encodes year-month and calendar intervals as text in JSON rows.

use arrow_array::temporal_conversions::{date32_to_datetime, time64ns_to_time};
use arrow_array::types::IntervalMonthDayNano;
use arrow_schema::{ArrowError, TimeUnit};
use chrono::Datelike;
use serde_json::Value;

use crate::documented::time_precision;

// Date32 and second timestamps exceed chrono's range. Project the day
// into a complete Gregorian cycle and restore the year afterwards.
pub(super) fn date(days: i64) -> String {
    let d = date32_to_datetime(days.rem_euclid(146_097) as i32).unwrap();
    let year = i64::from(d.year()) + 400 * days.div_euclid(146_097);
    let prefix = if year > 9999 {
        format!("+{year}")
    } else if year < 0 {
        format!("-{:04}", -year)
    } else {
        format!("{year:04}")
    };
    format!("{prefix}-{}", d.format("%m-%d"))
}

pub(super) fn timestamp(raw: i64, unit: &TimeUnit, typed: bool) -> String {
    let scale = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };
    let seconds = raw.div_euclid(scale);
    let ns = raw.rem_euclid(scale) * (1_000_000_000 / scale);
    let date = date(seconds.div_euclid(86_400));
    let s = seconds.rem_euclid(86_400);
    let separator = if typed { 'T' } else { ' ' };
    format!(
        "{date}{separator}{:02}:{:02}:{:02}{}",
        s / 3600,
        s / 60 % 60,
        s % 60,
        fraction(ns)
    )
}

fn fraction(ns: i64) -> String {
    if ns == 0 {
        String::new()
    } else if ns % 1000 == 0 {
        format!(".{:06}", ns / 1000)
    } else {
        format!(".{ns:09}")
    }
}

pub(super) fn duration(raw: i64, unit: &TimeUnit, ty: &Value) -> Result<Value, ArrowError> {
    // Without a declared interval, preserve units and every bit of the value.
    if ty
        .as_str()
        .is_some_and(|name| name.starts_with("duration("))
    {
        return Ok(raw.into());
    }
    let micros = match unit {
        TimeUnit::Second => raw.checked_mul(1_000_000),
        TimeUnit::Millisecond => raw.checked_mul(1000),
        TimeUnit::Microsecond => Some(raw),
        TimeUnit::Nanosecond => (raw % 1000 == 0).then_some(raw / 1000),
    };
    let tick = ty.as_str().and_then(crate::sql_result::interval_tick);
    micros
        .filter(|us| tick.is_some_and(|n| us % n == 0))
        .map(Value::from)
        .ok_or_else(|| ArrowError::CastError(format!("{raw} {unit:?} ticks cannot represent {ty}")))
}

pub(super) fn time(ns: i64, ty: &Value, preserve: bool) -> Result<Value, ArrowError> {
    if preserve && ns == 86_400_000_000_000 {
        return Ok("24:00:00".into());
    }
    let time = time64ns_to_time(ns)
        .filter(|_| {
            (0..86_400_000_000_000).contains(&ns)
                && (ty == "time(9)"
                    || time_precision(ty).is_some_and(|p| ns % 10_i64.pow(9 - p) == 0))
        })
        .ok_or_else(|| ArrowError::CastError(format!("{ns} nanoseconds cannot represent {ty}")))?;
    Ok(format!(
        "{}{}",
        time.format("%H:%M:%S"),
        fraction(ns % 1_000_000_000)
    )
    .into())
}

// Spark's JSON representation always includes both fields. The logical
// type still distinguishes YEAR, MONTH and YEAR TO MONTH.
pub(super) fn year_month(months: i32, ty: &Value) -> Result<Value, ArrowError> {
    if ty == "interval year" && months % 12 != 0 {
        return Err(ArrowError::CastError(format!(
            "{months} months cannot represent {ty}"
        )));
    }
    let sign = if months < 0 { "-" } else { "" };
    let n = months.unsigned_abs();
    Ok(format!("INTERVAL '{sign}{}-{}' YEAR TO MONTH", n / 12, n % 12).into())
}

pub(super) fn calendar(value: IntervalMonthDayNano) -> Result<Value, ArrowError> {
    if value.nanoseconds % 1000 != 0 {
        return Err(ArrowError::CastError(
            "Spark calendar intervals require whole microseconds".into(),
        ));
    }
    let micros = value.nanoseconds / 1000;
    let mut parts = Vec::new();
    // Months, days and elapsed time carry independent signs. Elapsed hours
    // can exceed 24 and must not change the number of calendar days.
    for (count, unit) in [
        (i64::from(value.months / 12), "years"),
        (i64::from(value.months % 12), "months"),
        (i64::from(value.days), "days"),
        (micros / 3_600_000_000, "hours"),
        (micros / 60_000_000 % 60, "minutes"),
    ] {
        if count != 0 {
            parts.push(format!("{count} {unit}"));
        }
    }
    let rem = micros % 60_000_000;
    if rem != 0 || parts.is_empty() {
        let sign = if rem < 0 { "-" } else { "" };
        let abs = rem.unsigned_abs();
        let seconds = format!("{sign}{}.{:06}", abs / 1_000_000, abs % 1_000_000);
        let seconds = seconds.trim_end_matches('0').trim_end_matches('.');
        parts.push(format!("{seconds} seconds"));
    }
    Ok(parts.join(" ").into())
}
