//! Keep failure descriptions and the comparison that produced them together.

use std::fmt::Debug;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{Case, FailureKind, Outcome, QueryResult, TypedRows};

/// Which Spark cases to execute and how to compare their results.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    /// Successful Spark queries. Compare types and rows by position, ignoring
    /// only top-level column names.
    Data,
    /// Successful Spark queries, including names where Spark recorded them.
    Schema,
    /// All queries, including expected SQL errors and their conditions.
    #[default]
    Full,
}

impl std::fmt::Display for Profile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Data => "data",
            Self::Schema => "schema",
            Self::Full => "full",
        })
    }
}

impl Profile {
    /// Decide from Spark's expectation, before sending SQL to an executor.
    pub fn includes<E: Expectation>(self, case: &Case<E>) -> bool {
        self == Self::Full || !case.expected.expects_error()
    }
}

pub(crate) type Difference = (FailureKind, String);

/// The reference format determines the comparison rules and result type.
/// Callers supply query results. They do not implement this trait.
pub trait Expectation: Debug + Sized {
    type Output: Debug;

    /// Whether Spark returned a SQL error for this case.
    fn expects_error(&self) -> bool {
        false
    }

    fn agrees(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> bool {
        Self::difference(case, actual, window_us).is_none()
    }

    /// Compare data by position. Formats without output labels use their
    /// usual type, row and time-window checks.
    fn data_difference(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> Option<(FailureKind, String)> {
        Self::difference(case, actual, window_us)
    }

    /// Return the first difference, with one-based column and row numbers.
    fn difference(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> Option<(FailureKind, String)>;
}

pub(crate) fn columns<T: PartialEq + Serialize>(
    expected: &[T],
    actual: &[T],
) -> Option<Difference> {
    let reason = if expected.len() != actual.len() {
        format!("expected {} columns, got {}", expected.len(), actual.len())
    } else {
        let i = expected.iter().zip(actual).position(|(a, b)| a != b)?;
        format!(
            "column {} expected {}, got {}",
            i + 1,
            json!(expected[i]),
            json!(actual[i])
        )
    };
    Some((FailureKind::TypeMismatch, reason))
}

pub(crate) fn rows<T: PartialEq + Serialize>(
    expected: &[Vec<T>],
    actual: &[Vec<T>],
) -> Option<Difference> {
    let reason = if expected.len() != actual.len() {
        format!("expected {} rows, got {}", expected.len(), actual.len())
    } else {
        let (i, (a, b)) = expected
            .iter()
            .zip(actual)
            .enumerate()
            .find(|(_, (a, b))| a != b)?;
        if a.len() != b.len() {
            format!("row {} expected {} cells, got {}", i + 1, a.len(), b.len())
        } else {
            let j = a.iter().zip(b).position(|(x, y)| x != y)?;
            format!(
                "row {}, column {} expected {}, got {}",
                i + 1,
                j + 1,
                json!(a[j]),
                json!(b[j])
            )
        }
    };
    Some((FailureKind::ValueMismatch, reason))
}

fn result_rows(
    expected: &QueryResult,
    actual: &QueryResult,
    unordered: bool,
) -> Option<Difference> {
    if expected.rows == actual.rows {
        return None;
    }
    let canonical = |result: &QueryResult| {
        let mut rows = result.rows.clone();
        // Spark and clients that widen floats before printing can encode
        // the same bits differently. Round trip at the declared width.
        for row in &mut rows {
            for (cell, column) in row.iter_mut().zip(&result.schema) {
                let Some(text) = cell else { continue };
                let number = match column.data_type.as_str() {
                    ty if ty.starts_with("decimal(") => {
                        crate::sql_result::canonical_decimal(text, ty);
                        continue;
                    }
                    "float" => text.parse::<f32>().ok().map(f64::from),
                    "double" => text.parse::<f64>().ok(),
                    _ => None,
                };
                if let Some(n) = number.filter(|n| n.is_finite()) {
                    *text = n.to_string();
                }
            }
        }
        if unordered {
            // Sort whole rows. Duplicates and array element order matter.
            rows.sort_unstable();
        }
        rows
    };
    rows(&canonical(expected), &canonical(actual))
}

fn named(expected: &QueryResult, actual: &QueryResult, unordered: bool) -> Option<Difference> {
    columns(&expected.schema, &actual.schema).or_else(|| result_rows(expected, actual, unordered))
}

fn by_position(
    expected: &QueryResult,
    actual: &QueryResult,
    unordered: bool,
) -> Option<Difference> {
    if expected.schema.len() != actual.schema.len() {
        return columns(&expected.schema, &actual.schema);
    }
    for (i, (a, b)) in expected.schema.iter().zip(&actual.schema).enumerate() {
        if a.data_type != b.data_type {
            return Some((
                FailureKind::TypeMismatch,
                format!(
                    "column {} expected type {}, got {}",
                    i + 1,
                    a.data_type,
                    b.data_type
                ),
            ));
        }
    }
    result_rows(expected, actual, unordered)
}

fn compare_success<T>(
    expected: &T,
    actual: &Outcome<T>,
    success: impl FnOnce(&T, &T) -> Option<Difference>,
) -> Option<Difference> {
    match actual {
        Outcome::Success { result } => success(expected, result),
        Outcome::Failure { error, .. } => Some((
            FailureKind::ErrorMismatch,
            format!("expected success, got error {error}"),
        )),
        Outcome::Unsupported { reason } => Some((FailureKind::Unsupported, reason.clone())),
        Outcome::InputError { reason } => Some((FailureKind::InputError, reason.clone())),
        Outcome::EngineError { reason } => Some((FailureKind::EngineError, reason.clone())),
        Outcome::Timeout { reason } => Some((FailureKind::Timeout, reason.clone())),
        Outcome::RunnerError { reason } => Some((FailureKind::RunnerError, reason.clone())),
    }
}

// Apache golden files record the SQL condition without plan types. In
// documented examples an empty list can mean the query failed before planning.
enum ErrorTypes {
    IfRecorded,
    Exact,
}

fn compare<T>(
    expected: &Outcome<T>,
    actual: &Outcome<T>,
    error_types: ErrorTypes,
    success: impl FnOnce(&T, &T) -> Option<Difference>,
) -> Option<Difference> {
    use Outcome::*;
    let (error, types) = match expected {
        Success { result } => return compare_success(result, actual, success),
        Failure { error, types } => (error, types),
        _ => {
            return Some((FailureKind::RunnerError, "invalid reference outcome".into()));
        }
    };
    let reason = match actual {
        Success { .. } => format!("expected error {error}, got success"),
        Failure {
            error: other,
            types: ts,
        } if error == other || crate::leading_sql_condition(other) == Some(error.as_str()) => {
            return match error_types {
                ErrorTypes::IfRecorded if types.is_empty() => None,
                _ => columns(types, ts),
            };
        }
        Failure { error: other, .. } => format!("expected error {error}, got error {other}"),
        Unsupported { reason } => return Some((FailureKind::Unsupported, reason.clone())),
        InputError { reason } => return Some((FailureKind::InputError, reason.clone())),
        EngineError { reason } => return Some((FailureKind::EngineError, reason.clone())),
        Timeout { reason } => return Some((FailureKind::Timeout, reason.clone())),
        RunnerError { reason } => return Some((FailureKind::RunnerError, reason.clone())),
    };
    Some((FailureKind::ErrorMismatch, reason))
}

impl Expectation for QueryResult {
    type Output = QueryResult;

    fn difference(
        case: &Case<Self>,
        actual: &Outcome<QueryResult>,
        _: Option<[u64; 2]>,
    ) -> Option<Difference> {
        compare_success(&case.expected, actual, |a, b| named(a, b, case.unordered))
    }

    fn data_difference(
        case: &Case<Self>,
        actual: &Outcome<QueryResult>,
        _: Option<[u64; 2]>,
    ) -> Option<Difference> {
        compare_success(&case.expected, actual, |a, b| {
            by_position(a, b, case.unordered)
        })
    }
}

impl Expectation for Outcome<QueryResult> {
    type Output = QueryResult;

    fn expects_error(&self) -> bool {
        matches!(self, Self::Failure { .. })
    }

    fn difference(case: &Case<Self>, actual: &Self, _: Option<[u64; 2]>) -> Option<Difference> {
        compare(&case.expected, actual, ErrorTypes::IfRecorded, |a, b| {
            named(a, b, case.unordered)
        })
    }

    fn data_difference(
        case: &Case<Self>,
        actual: &Outcome<QueryResult>,
        _: Option<[u64; 2]>,
    ) -> Option<Difference> {
        compare(&case.expected, actual, ErrorTypes::IfRecorded, |a, b| {
            by_position(a, b, case.unordered)
        })
    }
}

impl Expectation for Outcome<TypedRows> {
    type Output = TypedRows;

    fn expects_error(&self) -> bool {
        matches!(self, Self::Failure { .. })
    }

    fn difference(
        case: &Case<Self>,
        actual: &Self,
        window_us: Option<[u64; 2]>,
    ) -> Option<Difference> {
        compare(&case.expected, actual, ErrorTypes::Exact, |a, b| {
            case.compare_rows(a, b, window_us)
        })
    }
}
