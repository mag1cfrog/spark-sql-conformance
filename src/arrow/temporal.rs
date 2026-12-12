//! Spark encodes year-month and calendar intervals as text in JSON rows.

use arrow_array::temporal_conversions::time64ns_to_time;
use arrow_array::types::IntervalMonthDayNano;
use arrow_schema::ArrowError;
use serde_json::Value;

use crate::documented::time_precision;

// The last interval field determines the smallest representable step in microseconds.
pub(super) fn interval_tick(ty: &Value) -> Option<i64> {
    const MINUTE: i64 = 60_000_000;
    match ty.as_str()? {
        "interval day" => Some(24 * 60 * MINUTE),
        "interval hour" | "interval day to hour" => Some(60 * MINUTE),
        "interval minute" | "interval hour to minute" | "interval day to minute" => Some(MINUTE),
        "interval second"
        | "interval minute to second"
        | "interval hour to second"
        | "interval day to second" => Some(1),
        _ => None,
    }
}

pub(super) fn time(ns: i64, ty: &Value) -> Result<Value, ArrowError> {
    let time = time64ns_to_time(ns)
        .filter(|_| {
            (0..86_400_000_000_000).contains(&ns)
                && time_precision(ty).is_some_and(|p| ns % 10_i64.pow(9 - p) == 0)
        })
        .ok_or_else(|| ArrowError::CastError(format!("{ns} nanoseconds cannot represent {ty}")))?;
    let pattern = if ns % 1_000_000_000 == 0 {
        "%H:%M:%S"
    } else {
        "%H:%M:%S%.6f"
    };
    Ok(time.format(pattern).to_string().into())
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
