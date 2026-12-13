//! Frozen Spark SQL examples from the registration review.

use chrono::{NaiveTime, Timelike};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::compare::{Difference, columns, rows, rows_with};
use crate::{Case, Expectation, FailureKind, Outcome, Suite};

/// Load the 1,432 documented queries in both ANSI modes. These examples
/// compare executed types and row multisets. Column labels were not captured.
pub fn documented_examples() -> serde_json::Result<Suite<Outcome<TypedRows>>> {
    crate::SparkVersion::default().documented_examples()
}

/// Use Spark JSON types in column order. Keep booleans and integers as JSON
/// values. Encode decimals as text, floats with Python's `float.hex()`,
/// binary as base64, and dates and times as ISO strings. Arrays and structs
/// are ordered lists. Maps are unordered lists of key-value pairs. Day-time intervals
/// use microseconds. Calendar and year-month intervals use Spark's JSON text.
/// For a non-null VARIANT, use [crate::SqlResult::variant_cell] to encode
/// its decoded value or [crate::SqlResult::variant_json] for exact JSON text.
/// SQL NULL is always [Value::Null].
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TypedRows {
    pub types: Vec<Value>,
    pub rows: Vec<Vec<Value>>,
}

impl Case<Outcome<TypedRows>> {
    /// Check a documented query. Clock queries require the actual query's
    /// start and finish times in microseconds since the Unix epoch.
    pub fn matches(&self, actual: &Outcome<TypedRows>, window_us: Option<[u64; 2]>) -> bool {
        Outcome::agrees(self, actual, window_us)
    }

    pub(crate) fn compare_rows(
        &self,
        expected: &TypedRows,
        actual: &TypedRows,
        window_us: Option<[u64; 2]>,
        tolerance: crate::FloatTolerance,
    ) -> Option<Difference> {
        if let Some(diff) = columns(&expected.types, &actual.types) {
            return Some(diff);
        }
        if expected.rows.len() != actual.rows.len()
            || actual.rows.iter().any(|r| r.len() != actual.types.len())
        {
            return rows(&expected.rows, &actual.rows);
        }
        let first = actual.rows.first().and_then(|row| row.first());
        match self.id.as_str() {
            "scalar.datetime.unix_timestamp/01"
            | "scalar.datetime.current_time/01"
            | "scalar.datetime.current_time/02"
            | "scalar.datetime.current_time/03"
            | "scalar.datetime.current_time/04"
            | "scalar.datetime.current_time/05" => {
                let Some(window) = window_us else {
                    return Some((
                        FailureKind::RunnerError,
                        "clock query requires window_us".into(),
                    ));
                };
                let valid = first
                    .zip(actual.types.first())
                    .is_some_and(|(cell, ty)| clock_matches(ty, cell, window));
                (!valid).then(|| (FailureKind::ValueMismatch, format!(
                    "expected a clock value at the declared precision within window_us {window:?}, got {}",
                    first.unwrap_or(&Value::Null)
                )))
            }
            // All three values tie. Every row of the same window must agree.
            "aggregate.aggregate.mode/04" | "window.window.mode/04" => {
                let valid = matches!(first.and_then(Value::as_i64), Some(-10 | 0 | 10))
                    && actual.rows.iter().all(|r| r.first() == first);
                (!valid).then(|| {
                    (
                        FailureKind::ValueMismatch,
                        format!(
                            "expected a consistent mode of -10, 0 or 10, got {}",
                            Value::from(actual.rows.clone())
                        ),
                    )
                })
            }
            _ if expected.rows == actual.rows => None,
            _ => {
                let set = matches!(
                    self.id.as_str(),
                    "aggregate.aggregate.collect_set/01" | "window.window.collect_set/01"
                );
                let a = canonical_rows(expected, set);
                let b = canonical_rows(actual, set);
                let floats = expected
                    .types
                    .iter()
                    .any(|ty| ty == "float" || ty == "double");
                rows_with(&a, &b, floats && !tolerance.is_exact(), |j, x, y| {
                    if tolerance.is_exact() {
                        return false;
                    }
                    match (
                        expected.types.get(j).and_then(Value::as_str),
                        x.as_str(),
                        y.as_str(),
                    ) {
                        (Some(ty), Some(x), Some(y)) => tolerance.typed(ty, x, y),
                        _ => false,
                    }
                })
                .map(|(kind, reason)| (kind, format!("after sorting, {reason}")))
            }
        }
    }
}

fn canonical_rows(result: &TypedRows, set: bool) -> Vec<Vec<Value>> {
    let mut rows = result.rows.clone();
    for row in &mut rows {
        for (cell, ty) in row.iter_mut().zip(&result.types) {
            canonicalize_cell(cell, ty);
            if set && let Some(items) = cell.as_array_mut() {
                items.sort_by_cached_key(Value::to_string);
            }
        }
    }
    rows.sort_by_cached_key(|row| row.iter().map(Value::to_string).collect::<Vec<_>>());
    rows
}

// Map entries can arrive in any order, including inside an ordered array or struct.
fn canonicalize_cell(cell: &mut Value, ty: &Value) {
    if let (Value::String(text), Some(ty)) = (&mut *cell, ty.as_str()) {
        crate::sql_result::canonical_decimal(text, ty);
        return;
    }
    let Some(items) = cell.as_array_mut() else {
        return;
    };
    match ty["type"].as_str() {
        Some("array") => {
            for item in items {
                canonicalize_cell(item, &ty["elementType"]);
            }
        }
        Some("struct") => {
            if let Some(fields) = ty["fields"].as_array() {
                for (item, field) in items.iter_mut().zip(fields) {
                    canonicalize_cell(item, &field["type"]);
                }
            }
        }
        Some("map") => {
            for pair in items.iter_mut() {
                if let Some([key, value]) = pair.as_array_mut().map(Vec::as_mut_slice) {
                    canonicalize_cell(key, &ty["keyType"]);
                    canonicalize_cell(value, &ty["valueType"]);
                }
            }
            items.sort_by_cached_key(Value::to_string);
        }
        _ => {}
    }
}

pub(crate) fn time_precision(ty: &Value) -> Option<u32> {
    let digits = ty.as_str()?.strip_prefix("time(")?.strip_suffix(')')?;
    match digits.as_bytes() {
        [digit @ b'0'..=b'6'] => Some(u32::from(digit - b'0')),
        _ => None,
    }
}

fn clock_matches(ty: &Value, cell: &Value, [start, end]: [u64; 2]) -> bool {
    if start > end {
        return false;
    }
    const SECOND: u64 = 1_000_000;
    const DAY: u64 = 86_400 * SECOND;
    if ty == "long" {
        return cell
            .as_u64()
            .is_some_and(|s| (start / SECOND..=end / SECOND).contains(&s));
    }
    let Some(precision) = time_precision(ty) else {
        return false;
    };
    let Some(t) = cell.as_str().and_then(|s| s.parse::<NaiveTime>().ok()) else {
        return false;
    };
    let tick = 10_u64.pow(6 - precision);
    let nanos = u64::from(t.nanosecond());
    if nanos >= 1_000_000_000 || !nanos.is_multiple_of(tick * 1000) {
        return false;
    }
    // The first possible value is the start truncated to Spark's declared
    // precision. Count forward modulo a day to handle midnight in UTC.
    let time = u64::from(t.num_seconds_from_midnight()) * SECOND + nanos / 1000;
    let first = start / tick * tick;
    (time + DAY - first % DAY) % DAY <= end - first
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeMap;

    #[test]
    fn complete_capture_in_both_modes() -> serde_json::Result<()> {
        let suite = documented_examples()?;
        assert_eq!(
            (suite.spark_version.as_str(), suite.timezone.as_str()),
            ("4.2.0", "UTC")
        );
        assert!(suite.tables.is_empty());
        let mut modes = [BTreeMap::new(), BTreeMap::new()];
        let mut errors = 0;
        for case in &suite.cases {
            let idx = usize::from(case.ansi);
            assert!(modes[idx].insert(&case.id, &case.sql).is_none());
            match &case.expected {
                Outcome::Unsupported { .. }
                | Outcome::InputError { .. }
                | Outcome::EngineError { .. }
                | Outcome::Timeout { .. }
                | Outcome::RunnerError { .. } => {
                    panic!("invalid reference outcome")
                }
                Outcome::Failure { error, .. } => {
                    errors += 1;
                    assert!(!error.is_empty());
                }
                Outcome::Success { result } => {
                    assert!(result.rows.iter().all(|r| r.len() == result.types.len()));
                }
            }
        }
        assert_eq!(errors, 184);
        assert_eq!(modes[0].len(), 1432);
        assert_eq!(modes[0], modes[1]);
        Ok(())
    }

    #[test]
    fn typed_decimals_match_across_renderers_without_float_rounding() -> serde_json::Result<()> {
        let case: Case<Outcome<TypedRows>> = serde_json::from_value(json!({
            "id":"decimal", "ansi":true, "sql":"SELECT amount",
            "result":{"types":["decimal(38,10)"], "rows":[["-1.230E-7"], ["9007199254740992.0000000001"]]}
        }))?;
        let actual = |value: &str| Outcome::Success {
            result: TypedRows {
                types: vec![json!("decimal(38,10)")],
                rows: vec![vec![json!(value)], vec![json!("-0.0000001230")]],
            },
        };
        assert!(case.matches(&actual("90071992547409920000000001E-10"), None));
        assert!(!case.matches(&actual("90071992547409920000000002E-10"), None));
        assert!(!case.matches(&actual("90071992547409920000000001E-11"), None));
        Ok(())
    }

    #[test]
    fn match_errors_by_condition_and_available_types() -> serde_json::Result<()> {
        let case: Case<Outcome<TypedRows>> = serde_json::from_value(json!({
            "id":"bad", "ansi":true, "sql":"SELECT 1 / 0",
            "error":"DIVIDE_BY_ZERO", "types":["double"]
        }))?;
        assert!(case.matches(&case.expected, None));
        for actual in [
            json!({"error":"PARSE_SYNTAX_ERROR","types":["double"]}),
            json!({"error":"DIVIDE_BY_ZERO"}),
            json!({"result":{"types":["double"],"rows":[[null]]}}),
        ] {
            assert!(!case.matches(&serde_json::from_value(actual)?, None));
        }
        Ok(())
    }

    #[test]
    fn preserve_multiplicity_nested_order_and_types() -> serde_json::Result<()> {
        let case: Case<Outcome<TypedRows>> = serde_json::from_value(json!({
            "id":"arrays", "ansi":true, "sql":"SELECT array(1L,2L) UNION ALL SELECT NULL UNION ALL SELECT NULL",
            "result":{"types":[{"type":"array","elementType":"long"}],"rows":[[[1,2]], [null], [null]]}
        }))?;
        let matches = |rows: Value| -> serde_json::Result<bool> {
            let actual = Outcome::Success {
                result: TypedRows {
                    types: vec![json!({"type":"array","elementType":"long"})],
                    rows: serde_json::from_value(rows)?,
                },
            };
            Ok(case.matches(&actual, None))
        };
        assert!(matches(json!([[null], [[1, 2]], [null]]))?);
        assert!(!matches(json!([[[2, 1]], [null], [null]]))?);
        assert!(!matches(json!([[[1, 2]], [null]]))?);
        assert!(!matches(json!([[[1, 2]], [null], ["NULL"]]))?);
        let different_type = json!({"result":{
            "types":[{"type":"array","elementType":"integer"}], "rows":[[[1,2]], [null], [null]]
        }});
        assert!(!case.matches(&serde_json::from_value(different_type)?, None));
        Ok(())
    }

    #[test]
    fn only_map_entries_are_unordered_inside_arrays_and_structs() {
        let mapping = json!({"type":"map", "keyType":"integer", "valueType":"string"});
        let record = json!({"type":"struct", "fields":[{"name":"m","type":mapping}]});
        let rows = |items: Value| TypedRows {
            types: vec![json!({"type":"array","elementType":record})],
            rows: vec![vec![items]],
        };
        let original = json!([[[1, "a"], [2, "b"]]]);
        let reversed = json!([[[2, "b"], [1, "a"]]]);
        let swapped = json!([[[1, "b"], [2, "a"]]]);
        let duplicate = json!([[[1, "a"], [1, "a"]]]);
        let canonical = |items| canonical_rows(&rows(items), false);
        let expected = canonical(json!([original, null]));
        assert_eq!(expected, canonical(json!([reversed, null])));
        assert_ne!(expected, canonical(json!([null, original])));
        assert_ne!(expected, canonical(json!([swapped, null])));
        assert_ne!(expected, canonical(json!([duplicate, null])));
    }

    #[test]
    fn compare_sets_maps_and_tied_modes_by_sql_semantics() -> Result<(), Box<dyn std::error::Error>>
    {
        let suite = documented_examples()?;
        let check = |id: &str, rows: Value| -> Result<bool, Box<dyn std::error::Error>> {
            let case = suite
                .cases
                .iter()
                .find(|case| case.id == id)
                .ok_or("missing case")?;
            let Outcome::Success { result } = &case.expected else {
                return Err("expected reference rows".into());
            };
            let actual = Outcome::Success {
                result: TypedRows {
                    types: result.types.clone(),
                    rows: serde_json::from_value(rows)?,
                },
            };
            Ok(case.matches(&actual, None))
        };
        assert!(check(
            "aggregate.aggregate.collect_set/01",
            json!([[[2, 1]]])
        )?);
        assert!(!check(
            "aggregate.aggregate.collect_set/01",
            json!([[[2, 2]]])
        )?);
        assert!(check(
            "scalar.lambda.map_filter/01",
            json!([[[[3, -1], [1, 0]]]])
        )?);
        assert!(check("window.window.mode/04", json!([[10], [10], [10]]))?);
        assert!(!check("window.window.mode/04", json!([[10], [0], [10]]))?);
        assert!(!check("window.window.mode/04", json!([[1], [1], [1]]))?);
        Ok(())
    }

    #[test]
    fn clock_checks_precision_and_midnight_without_accepting_stale_values() {
        let window = [86_399_123_456, 86_400_000_001];
        let time = |p, s: &str| clock_matches(&json!(format!("time({p})")), &json!(s), window);
        assert!(time(3, "23:59:59.123000"));
        assert!(time(6, "00:00:00.000001"));
        assert!(!time(6, "23:59:59.123000"));
        assert!(!time(3, "23:59:59.123456"));
        assert!(!time(0, "00:00:01"));
        assert!(!time(6, "invalid"));
        assert!(clock_matches(&json!("long"), &json!(86400), window));
        assert!(!clock_matches(&json!("long"), &json!(86398), window));
    }
}
