//! Separate returned data from matching SQL errors without changing the score.

use std::collections::BTreeMap;

use crate::{Expectation, FailureKind, Observation, Profile, Report, Suite, SuiteReport};
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Default, Serialize)]
pub(super) struct Coverage {
    expected_rows: Count,
    expected_sql_error: Count,
}

#[derive(Default, Serialize)]
struct Count {
    total: usize,
    passed: usize,
}

/// Both scores use the same replies for queries that Spark ran successfully.
#[derive(Default, Serialize)]
pub struct RowComparison {
    pub total: usize,
    pub data_passed: usize,
    pub schema_passed: usize,
    pub column_names_only: usize,
    /// Data passes that would fail with exact floating-point comparison.
    #[serde(skip_serializing_if = "crate::report::zero")]
    pub within_tolerance: usize,
}

impl RowComparison {
    pub(super) fn combine(reports: &[SuiteReport]) -> Self {
        let mut result = Self::default();
        for r in reports {
            let c = &r.row_comparison;
            result.total += c.total;
            result.data_passed += c.data_passed;
            result.schema_passed += c.schema_passed;
            result.column_names_only += c.column_names_only;
            result.within_tolerance += c.within_tolerance;
        }
        result
    }

    pub(super) fn print(&self) {
        if self.total > 0 {
            println!(
                "Data: {}/{} ({:.2}%)  Schema: {}/{} ({:.2}%)  Column names only: {}",
                self.data_passed,
                self.total,
                100.0 * self.data_passed as f64 / self.total as f64,
                self.schema_passed,
                self.total,
                100.0 * self.schema_passed as f64 / self.total as f64,
                self.column_names_only
            );
        }
    }
}

impl Coverage {
    pub(super) fn for_suite<E: Expectation + Serialize>(
        suite: &Suite<E>,
        report: &Report,
        observations: &[Observation<E::Output>],
        retain_details: bool,
    ) -> serde_json::Result<(Self, RowComparison, Vec<Value>)>
    where
        E::Output: Serialize,
    {
        let mut result = Self::default();
        let mut rows = RowComparison::default();
        let mut details = Vec::new();
        // check_batch has already checked the keys and timing windows.
        let replies: BTreeMap<_, _> = observations
            .iter()
            .map(|o| ((o.id.as_str(), o.ansi), o))
            .collect();
        let mut failures = report.failures().iter().peekable();
        for case in &suite.cases {
            let failure = failures.next_if(|f| f.id == case.id && f.ansi == case.ansi);
            let actual = replies.get(&(case.id.as_str(), case.ansi)).copied();
            let error = case.expected.expects_error();
            let bucket = if error {
                &mut result.expected_sql_error
            } else {
                &mut result.expected_rows
            };
            bucket.total += 1;
            bucket.passed += usize::from(failure.is_none());

            // Strict comparison stops at the first schema difference. Recheck
            // rows before crediting a renamed column, including empty results.
            let tolerance = report.float_tolerance();
            let matches = |profile: Profile| {
                actual.is_some_and(|o| {
                    E::difference_with(
                        case,
                        &o.outcome,
                        o.window_us,
                        profile.with_float_tolerance(tolerance),
                    )
                    .is_none()
                })
            };
            let names_only = !error
                && actual.is_some()
                && match (report.profile(), failure) {
                    (Profile::Data, None) => !matches(Profile::Schema),
                    (Profile::Full | Profile::Schema, Some(f))
                        if f.kind == FailureKind::TypeMismatch =>
                    {
                        matches(Profile::Data)
                    }
                    _ => false,
                };
            let within_tolerance = !tolerance.is_exact()
                && !error
                && (failure.is_none() || names_only)
                && actual
                    .is_some_and(|o| E::data_difference(case, &o.outcome, o.window_us).is_some());
            if !error {
                rows.total += 1;
                rows.data_passed += usize::from(failure.is_none() || names_only);
                rows.schema_passed += usize::from(failure.is_none() && !names_only);
                rows.column_names_only += usize::from(names_only);
                rows.within_tolerance += usize::from(within_tolerance);
            }
            if !retain_details {
                continue;
            }
            // Keep 64-bit integers exact when the browser parses the report.
            let expected = serde_json::to_string_pretty(&case.expected)?;
            let observed = actual
                .map(|o| serde_json::to_string_pretty(&o.outcome))
                .transpose()?;
            let mut detail = json!({
                "id": case.id, "ansi": case.ansi, "sql": case.sql, "views": case.views,
                "expected": expected, "actual": observed, "expected_error": error,
                "window_us": actual.and_then(|o| o.window_us),
                "column_names_only": names_only, "failure": failure,
            });
            if within_tolerance {
                detail["within_tolerance"] = json!(true);
            }
            details.push(detail);
        }
        Ok((result, rows, details))
    }

    pub(super) fn combine(reports: &[SuiteReport]) -> Self {
        let mut result = Self::default();
        for report in reports {
            let counts = &report.coverage;
            result.expected_rows.total += counts.expected_rows.total;
            result.expected_rows.passed += counts.expected_rows.passed;
            result.expected_sql_error.total += counts.expected_sql_error.total;
            result.expected_sql_error.passed += counts.expected_sql_error.passed;
        }
        result
    }

    pub(super) fn print(&self) {
        if self.expected_rows.total > 0 {
            println!(
                "Expected rows: {}/{} passed",
                self.expected_rows.passed, self.expected_rows.total
            );
        }
        if self.expected_sql_error.total > 0 {
            println!(
                "Expected SQL errors: {}/{} passed",
                self.expected_sql_error.passed, self.expected_sql_error.total
            );
        }
    }
}
