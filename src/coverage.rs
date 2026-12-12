//! Separate returned data from matching SQL errors without changing the score.

use serde::Serialize;
use spark_sql_conformance::{Expectation, Report, Suite};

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

impl Coverage {
    pub(super) fn for_suite<E: Expectation>(suite: &Suite<E>, report: &Report) -> Self {
        let mut result = Self::default();
        // Reports preserve suite order even if the adapter replies out of order.
        let mut failures = report.failures().iter().peekable();
        for case in &suite.cases {
            let bucket = if case.expected.expects_error() {
                &mut result.expected_sql_error
            } else {
                &mut result.expected_rows
            };
            bucket.total += 1;
            if failures
                .next_if(|f| f.id == case.id && f.ansi == case.ansi)
                .is_none()
            {
                bucket.passed += 1;
            }
        }
        result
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
