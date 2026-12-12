//! Keep failure descriptions and the comparison that produced them together.

use std::fmt::Debug;

use serde::Serialize;
use serde_json::json;

use crate::{Case, FailureKind, Outcome, QueryResult, TypedRows};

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

fn named(expected: &QueryResult, actual: &QueryResult) -> Option<Difference> {
    columns(&expected.schema, &actual.schema).or_else(|| rows(&expected.rows, &actual.rows))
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
        Outcome::RunnerError { reason } => Some((FailureKind::RunnerError, reason.clone())),
    }
}

fn compare<T>(
    expected: &Outcome<T>,
    actual: &Outcome<T>,
    success: impl FnOnce(&T, &T) -> Option<Difference>,
) -> Option<Difference> {
    use Outcome::*;
    let (error, types) = match expected {
        Success { result } => return compare_success(result, actual, success),
        Failure { error, types } => (error, types),
        Unsupported { .. } | RunnerError { .. } => {
            return Some((FailureKind::RunnerError, "invalid reference outcome".into()));
        }
    };
    let reason = match actual {
        Success { .. } => format!("expected error {error}, got success"),
        Failure {
            error: other,
            types: ts,
        } if error == other => return columns(types, ts),
        Failure { error: other, .. } => format!("expected error {error}, got error {other}"),
        Unsupported { reason } => return Some((FailureKind::Unsupported, reason.clone())),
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
        compare_success(&case.expected, actual, named)
    }
}

impl Expectation for Outcome<QueryResult> {
    type Output = QueryResult;

    fn expects_error(&self) -> bool {
        matches!(self, Self::Failure { .. })
    }

    fn difference(case: &Case<Self>, actual: &Self, _: Option<[u64; 2]>) -> Option<Difference> {
        compare(&case.expected, actual, named)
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
        compare(&case.expected, actual, |a, b| {
            case.compare_rows(a, b, window_us)
        })
    }
}
