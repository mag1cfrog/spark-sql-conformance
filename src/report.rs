//! Results shared by in-process executors and the command line.

use std::fmt;

use serde::{Serialize, Serializer};

use crate::{Case, Expectation, Outcome};

/// Each failed case contributes to exactly one category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    ValueMismatch,
    /// Includes column names for suites that check them.
    TypeMismatch,
    /// The query succeeded on only one side or the error conditions differ.
    ErrorMismatch,
    /// The executor explicitly reported an unsupported feature.
    Unsupported,
    /// A missing observation or a problem running this case.
    RunnerError,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Failure {
    pub id: String,
    pub ansi: bool,
    pub kind: FailureKind,
    pub reason: String,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} ANSI={} {:?}: {}",
            self.id, self.ansi, self.kind, self.reason
        )
    }
}

/// Counts include every selected case, including unsupported queries.
#[derive(Debug, Default, PartialEq, Serialize)]
pub struct Summary {
    pub total: usize,
    pub passed: usize,
    pub value_mismatch: usize,
    pub type_mismatch: usize,
    pub error_mismatch: usize,
    pub unsupported: usize,
    pub runner_error: usize,
    /// Percentage of all selected cases that passed. Empty selections have no score.
    pub compatibility_percent: Option<f64>,
}

impl Summary {
    /// Combine suites by counting cases, regardless of suite size.
    pub fn from_reports<'a>(reports: impl IntoIterator<Item = &'a Report>) -> Self {
        let mut counts = Self::default();
        for report in reports {
            counts.total += report.total();
            counts.passed += report.passed();
            for failure in report.failures() {
                match failure.kind {
                    FailureKind::ValueMismatch => counts.value_mismatch += 1,
                    FailureKind::TypeMismatch => counts.type_mismatch += 1,
                    FailureKind::ErrorMismatch => counts.error_mismatch += 1,
                    FailureKind::Unsupported => counts.unsupported += 1,
                    FailureKind::RunnerError => counts.runner_error += 1,
                }
            }
        }
        if counts.total > 0 {
            counts.compatibility_percent = Some(100.0 * counts.passed as f64 / counts.total as f64);
        }
        counts
    }
}

/// A completed run. Failures appear in suite order, regardless of reply order.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub struct Report {
    total: usize,
    failures: Vec<Failure>,
}

impl Serialize for Report {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct View<'a> {
            summary: Summary,
            failures: &'a [Failure],
        }
        View {
            summary: self.summary(),
            failures: self.failures(),
        }
        .serialize(serializer)
    }
}

impl Report {
    pub(crate) fn new(total: usize) -> Self {
        Self {
            total,
            failures: Vec::new(),
        }
    }

    pub fn total(&self) -> usize {
        self.total
    }

    pub fn passed(&self) -> usize {
        self.total - self.failures.len()
    }

    pub fn is_success(&self) -> bool {
        self.failures.is_empty()
    }

    pub fn failures(&self) -> &[Failure] {
        &self.failures
    }

    pub fn summary(&self) -> Summary {
        Summary::from_reports([self])
    }

    pub(crate) fn record<E: Expectation>(
        &mut self,
        case: &Case<E>,
        actual: Option<&Outcome<E::Output>>,
        window_us: Option<[u64; 2]>,
    ) {
        let (kind, reason) = match actual {
            None => (FailureKind::RunnerError, "missing result".to_owned()),
            Some(Outcome::Unsupported { reason }) => (FailureKind::Unsupported, reason.clone()),
            Some(Outcome::RunnerError { reason }) => (FailureKind::RunnerError, reason.clone()),
            Some(outcome) if E::agrees(case, outcome, window_us) => return,
            Some(outcome) => (
                case.expected.mismatch_kind(outcome),
                format!("expected {:?}, got {outcome:?}", case.expected),
            ),
        };
        self.failures.push(Failure {
            id: case.id.clone(),
            ansi: case.ansi,
            kind,
            reason,
        });
    }
}
