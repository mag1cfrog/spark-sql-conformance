//! Separate returned data from matching SQL errors without changing the score.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{Value, json};
use spark_sql_conformance::{Expectation, FailureKind, Observation, Profile, Report, Suite};

use super::SuiteReport;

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
pub(super) struct RowComparison {
    total: usize,
    data_passed: usize,
    schema_passed: usize,
    column_names_only: usize,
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
        html: bool,
    ) -> (Self, RowComparison, Vec<Value>)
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
            let names_only = !error
                && actual.is_some_and(|o| match (report.profile(), failure) {
                    (Profile::Data, None) => !E::agrees(case, &o.outcome, o.window_us),
                    (Profile::Full | Profile::Schema, Some(f))
                        if f.kind == FailureKind::TypeMismatch =>
                    {
                        E::data_difference(case, &o.outcome, o.window_us).is_none()
                    }
                    _ => false,
                });
            if !error {
                rows.total += 1;
                rows.data_passed += usize::from(failure.is_none() || names_only);
                rows.schema_passed += usize::from(failure.is_none() && !names_only);
                rows.column_names_only += usize::from(names_only);
            }
            if html {
                // Keep 64-bit integers exact when the browser parses the report.
                let expected = serde_json::to_string_pretty(&case.expected)
                    .expect("serializable Spark answer");
                let observed = actual.map(|o| {
                    serde_json::to_string_pretty(&o.outcome).expect("serializable observation")
                });
                details.push(json!({
                    "id": case.id, "ansi": case.ansi, "sql": case.sql, "views": case.views,
                    "expected": expected, "actual": observed, "expected_error": error,
                    "window_us": actual.and_then(|o| o.window_us),
                    "column_names_only": names_only, "failure": failure,
                }));
            }
        }
        (result, rows, details)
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
