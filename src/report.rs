//! Results shared by in-process executors and the command line.

use std::collections::BTreeSet;
use std::fmt;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{Case, Comparison, Expectation, FloatTolerance, Outcome, Profile};

/// Each failed case contributes to exactly one category.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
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
    /// The engine rejected an input view or Arrow table.
    InputError,
    /// The engine crashed or failed outside normal SQL error handling.
    EngineError,
    /// The query exceeded its execution budget.
    Timeout,
}

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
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
#[derive(Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct Summary {
    pub total: usize,
    pub passed: usize,
    pub value_mismatch: usize,
    pub type_mismatch: usize,
    pub error_mismatch: usize,
    pub unsupported: usize,
    #[serde(default, skip_serializing_if = "zero")]
    pub input_error: usize,
    #[serde(default, skip_serializing_if = "zero")]
    pub engine_error: usize,
    #[serde(default, skip_serializing_if = "zero")]
    pub timeout: usize,
    pub runner_error: usize,
    /// Percentage of all selected cases that passed. Empty selections have no score.
    pub compatibility_percent: Option<f64>,
}

pub(crate) fn zero(count: &usize) -> bool {
    *count == 0
}

impl Summary {
    /// Engine faults, timeouts and harness failures always fail a baseline check.
    pub fn has_execution_errors(&self) -> bool {
        self.runner_error != 0 || self.engine_error != 0 || self.timeout != 0
    }

    /// Verify stored counts against the reports that produced them. Allow
    /// for rounding of a percentage during a JSON round trip.
    pub fn matches_reports<'a>(&self, reports: impl IntoIterator<Item = &'a Report>) -> bool {
        let mut counts = Self::from_reports(reports);
        if let (Some(a), Some(b)) = (self.compatibility_percent, counts.compatibility_percent)
            && (a - b).abs() <= 1e-12
        {
            counts.compatibility_percent = Some(a);
        }
        *self == counts
    }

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
                    FailureKind::InputError => counts.input_error += 1,
                    FailureKind::EngineError => counts.engine_error += 1,
                    FailureKind::Timeout => counts.timeout += 1,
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
    comparison: Comparison,
    total: usize,
    failures: Vec<Failure>,
}

impl<'de> Deserialize<'de> for Report {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct View {
            // Flattening buffers decimals as maps with serde_json/arbitrary_precision.
            #[serde(default)]
            profile: Profile,
            #[serde(default)]
            float_tolerance: FloatTolerance,
            summary: Summary,
            failures: Vec<Failure>,
        }
        let View {
            profile,
            float_tolerance,
            summary,
            failures,
        } = View::deserialize(deserializer)?;
        let total = summary.total;
        if failures.len() > total {
            return Err(D::Error::custom("more failures than cases"));
        }
        let mut keys = BTreeSet::new();
        for f in &failures {
            if !keys.insert((&f.id, f.ansi)) {
                return Err(D::Error::custom(format!(
                    "duplicate failure for {} ANSI={}",
                    f.id, f.ansi
                )));
            }
        }
        let report = Self {
            comparison: profile.with_float_tolerance(float_tolerance),
            total,
            failures,
        };
        if !summary.matches_reports([&report]) {
            return Err(D::Error::custom("summary does not match failures"));
        }
        Ok(report)
    }
}

impl Serialize for Report {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct View<'a> {
            #[serde(flatten)]
            comparison: Comparison,
            summary: Summary,
            failures: &'a [Failure],
        }
        View {
            comparison: self.comparison,
            summary: self.summary(),
            failures: self.failures(),
        }
        .serialize(serializer)
    }
}

impl Report {
    pub(crate) fn new(comparison: Comparison, total: usize) -> Self {
        Self {
            comparison,
            total,
            failures: Vec::new(),
        }
    }

    /// The selection and comparison rules used to produce this report.
    pub fn profile(&self) -> Profile {
        self.comparison.profile
    }

    pub fn float_tolerance(&self) -> FloatTolerance {
        self.comparison.float_tolerance
    }

    pub fn total(&self) -> usize {
        self.total
    }

    pub fn passed(&self) -> usize {
        self.total - self.failures.len()
    }

    /// True if at least one case ran and every selected case passed.
    pub fn is_success(&self) -> bool {
        self.total != 0 && self.failures.is_empty()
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
            Some(outcome) => match E::difference_with(case, outcome, window_us, self.comparison) {
                None => return,
                Some(difference) => difference,
            },
        };
        self.failures.push(Failure {
            id: case.id.clone(),
            ansi: case.ansi,
            kind,
            reason,
        });
    }
}
