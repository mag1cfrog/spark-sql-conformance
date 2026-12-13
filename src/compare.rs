//! Keep failure descriptions and the comparison that produced them together.

use std::fmt::Debug;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{Case, FailureKind, FloatTolerance, Outcome, QueryResult, TypedRows};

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

/// Rules shared by the Rust checker, CLI and baseline fingerprints.
/// Passing a [Profile] alone always uses exact floating-point comparisons.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub struct Comparison {
    #[serde(default)]
    pub profile: Profile,
    #[serde(default, skip_serializing_if = "FloatTolerance::is_exact")]
    pub float_tolerance: FloatTolerance,
}

impl From<Profile> for Comparison {
    fn from(profile: Profile) -> Self {
        Self {
            profile,
            ..Self::default()
        }
    }
}

impl Profile {
    /// Set error bounds for scalar FLOAT and DOUBLE values in this profile.
    pub fn with_float_tolerance(self, float_tolerance: FloatTolerance) -> Comparison {
        Comparison {
            profile: self,
            float_tolerance,
        }
    }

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

    /// Compare with the requested profile and floating-point bounds.
    /// Custom expectations keep their existing rules unless they opt in.
    fn difference_with(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
        comparison: Comparison,
    ) -> Option<Difference> {
        if comparison.profile == Profile::Data {
            Self::data_difference(case, actual, window_us)
        } else {
            Self::difference(case, actual, window_us)
        }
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
    rows_with(expected, actual, false, |_, _, _| false)
}

pub(crate) fn rows_with<T: PartialEq + Serialize>(
    expected: &[Vec<T>],
    actual: &[Vec<T>],
    unordered: bool,
    close: impl Fn(usize, &T, &T) -> bool,
) -> Option<Difference> {
    let different = |a: &[T], b: &[T]| {
        a.iter()
            .zip(b)
            .enumerate()
            .position(|(j, (x, y))| x != y && !close(j, x, y))
    };
    let reason = if expected.len() != actual.len() {
        format!("expected {} rows, got {}", expected.len(), actual.len())
    } else {
        let (i, a, b, column) =
            expected
                .iter()
                .zip(actual)
                .enumerate()
                .find_map(|(i, (a, b))| {
                    let column = different(a, b);
                    (a.len() != b.len() || column.is_some()).then_some((i, a, b, column))
                })?;
        // The caller has already sorted unordered results. A rounding change
        // can move a row across another row, so sorted positions may disagree.
        if unordered
            && can_pair(expected.len(), |i, j| {
                let (x, y) = (&expected[i], &actual[j]);
                x.len() == y.len() && different(x, y).is_none()
            })
        {
            return None;
        }
        if a.len() != b.len() {
            format!("row {} expected {} cells, got {}", i + 1, a.len(), b.len())
        } else {
            let j = column?;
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

// Approximate equality is not transitive. Find a one-to-one matching with
// augmenting paths, so a flexible row cannot consume another row's only match.
fn can_pair(n: usize, fits: impl Fn(usize, usize) -> bool) -> bool {
    let mut owner = vec![None; n];
    let mut paired = vec![None; n];
    for start in 0..n {
        let mut from = vec![None; n];
        let mut queue = std::collections::VecDeque::from([start]);
        'search: loop {
            let Some(i) = queue.pop_front() else {
                return false;
            };
            for j in 0..n {
                if from[j].is_some() || !fits(i, j) {
                    continue;
                }
                from[j] = Some(i);
                if let Some(other) = owner[j] {
                    queue.push_back(other);
                    continue;
                }
                // Flip the path back to the unmatched starting row.
                let mut free = j;
                loop {
                    let row = from[free].unwrap();
                    owner[free] = Some(row);
                    let Some(previous) = paired[row].replace(free) else {
                        break 'search;
                    };
                    free = previous;
                }
            }
        }
    }
    true
}

fn result_rows(
    expected: &QueryResult,
    actual: &QueryResult,
    unordered: bool,
    tolerance: FloatTolerance,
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
    let (a, b) = (canonical(expected), canonical(actual));
    if tolerance.is_exact()
        || !expected
            .schema
            .iter()
            .any(|c| matches!(c.data_type.as_str(), "float" | "double"))
    {
        return rows(&a, &b);
    }
    rows_with(&a, &b, unordered, |j, x, y| {
        let (Some(column), Some(x), Some(y)) = (expected.schema.get(j), x, y) else {
            return false;
        };
        tolerance.text(&column.data_type, x, y)
    })
}

fn result_difference(
    expected: &QueryResult,
    actual: &QueryResult,
    unordered: bool,
    comparison: Comparison,
) -> Option<Difference> {
    if comparison.profile != Profile::Data {
        return columns(&expected.schema, &actual.schema)
            .or_else(|| result_rows(expected, actual, unordered, comparison.float_tolerance));
    }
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
    result_rows(expected, actual, unordered, comparison.float_tolerance)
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
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> Option<Difference> {
        Self::difference_with(case, actual, window_us, Profile::Full.into())
    }

    fn data_difference(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> Option<Difference> {
        Self::difference_with(case, actual, window_us, Profile::Data.into())
    }

    fn difference_with(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        _: Option<[u64; 2]>,
        comparison: Comparison,
    ) -> Option<Difference> {
        compare_success(&case.expected, actual, |a, b| {
            result_difference(a, b, case.unordered, comparison)
        })
    }
}

impl Expectation for Outcome<QueryResult> {
    type Output = QueryResult;

    fn expects_error(&self) -> bool {
        matches!(self, Self::Failure { .. })
    }

    fn difference(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> Option<Difference> {
        Self::difference_with(case, actual, window_us, Profile::Full.into())
    }

    fn data_difference(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> Option<Difference> {
        Self::difference_with(case, actual, window_us, Profile::Data.into())
    }

    fn difference_with(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        _: Option<[u64; 2]>,
        comparison: Comparison,
    ) -> Option<Difference> {
        compare(&case.expected, actual, ErrorTypes::IfRecorded, |a, b| {
            result_difference(a, b, case.unordered, comparison)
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
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> Option<Difference> {
        Self::difference_with(case, actual, window_us, Profile::Full.into())
    }

    fn difference_with(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
        comparison: Comparison,
    ) -> Option<Difference> {
        compare(&case.expected, actual, ErrorTypes::Exact, |a, b| {
            case.compare_rows(a, b, window_us, comparison.float_tolerance)
        })
    }
}
