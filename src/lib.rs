#![doc = include_str!("../docs/public/sessions.md")]

#[cfg(feature = "arrow")]
mod arrow;
mod compare;
mod condition;
mod coverage;
mod documented;
mod inputs;
mod isolation;
mod json_slices;
mod report;
mod run_report;
mod runner;
mod spark_suite;
mod sql_result;
mod tolerance;
mod version;
mod window;

#[cfg(feature = "arrow")]
pub use arrow::{ArrowResult, FromArrow, inputs::ArrowTable};
pub use compare::{Comparison, Expectation, Profile};
pub use coverage::RowComparison;
pub use documented::{TypedRows, documented_examples};
pub use inputs::InputMode;
pub use report::{Failure, FailureKind, Report, Summary};
pub use run_report::{REPORT_VERSION, RunReport, SetupFailure, SuiteReport, suite_sha256};
pub use runner::{Observation, Outcome, ProfiledSuite, Query};
pub use spark_suite::{
    ExecutionError, SparkCase, SparkSuite, SqlDiagnostic, leading_sql_condition,
};
pub use sql_result::SqlResult;
pub use tolerance::FloatTolerance;
pub use version::SparkVersion;

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Load the two input tables and Spark 4.2.0 results without starting Spark.
pub fn registered_queries() -> serde_json::Result<Suite> {
    SparkVersion::default().registered_queries()
}

/// Read-only queries from Apache Spark v4.2.0's SQLQueryTestSuite.
/// Register each query's [Query::views] in order before executing it. Each
/// ID gives the relative file path and one-based statement number, including
/// setup and cleanup statements in the original file.
/// Reproduce with `python3 fixtures/import_apache.py PATH_TO_SQL_TESTS --check`.
pub fn apache_queries() -> serde_json::Result<Suite<Outcome<QueryResult>>> {
    SparkVersion::default().apache_queries()
}

/// Standalone SQL regressions with both ANSI settings, checked against PySpark.
/// Each case records the executed column names and types or an error condition.
pub fn regression_queries() -> serde_json::Result<Suite<Outcome<QueryResult>>> {
    SparkVersion::default().regression_queries()
}

/// Reference results for queries sharing one set of logical inputs.
#[derive(Debug, Deserialize)]
pub struct Suite<T = QueryResult> {
    /// Version of Apache Spark that produced the results.
    pub spark_version: String,
    /// Spark session time zone for every case.
    pub timezone: String,
    /// Table name to SELECT statement defining its rows and column names.
    pub tables: BTreeMap<String, String>,
    /// Each query appears once per applicable ANSI setting.
    pub cases: Vec<Case<T>>,
}

/// A read-only query that defines one local input view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct View {
    pub name: String,
    pub sql: String,
}

/// One read-only query. The pair (id, ansi) identifies an observation.
#[derive(Debug, Deserialize)]
pub struct Case<T = QueryResult> {
    /// Stable query name across ANSI settings.
    pub id: String,
    /// Value of spark.sql.ansi.enabled.
    pub ansi: bool,
    /// SQL to submit unchanged.
    pub sql: String,
    /// Complete ordered set of local inputs for this case, in addition to suite tables.
    #[serde(default)]
    pub views: Vec<View>,
    /// Compare the rows as a multiset when their order is unspecified.
    #[serde(default)]
    pub unordered: bool,
    /// Spark reference answer for this query and ANSI mode.
    #[serde(flatten)]
    pub expected: T,
}

/// Compare columns in order and preserve duplicate rows.
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(try_from = "TextResult")]
pub struct QueryResult {
    /// Executed names and SQL types, excluding nullability and metadata.
    pub schema: Vec<Column>,
    /// Non-null cells use Spark's captured text, including decimal scale.
    /// SQL NULL is None, distinct from the string "NULL".
    pub rows: Vec<Vec<Option<String>>>,
}

// The 0.1 text format allowed extra fields such as elapsed_ms. Keep
// accepting those, but reject a second result encoding even if it is null.
#[derive(Deserialize)]
struct TextResult {
    schema: Vec<Column>,
    rows: Vec<Vec<Option<String>>>,
    #[serde(flatten)]
    extra: BTreeMap<String, serde::de::IgnoredAny>,
}

impl TryFrom<TextResult> for QueryResult {
    type Error = &'static str;

    fn try_from(result: TextResult) -> Result<Self, Self::Error> {
        if ["names", "types", "ipc_base64"]
            .iter()
            .any(|k| result.extra.contains_key(*k))
        {
            return Err("cannot mix schema with names, types or ipc_base64");
        }
        Ok(Self {
            schema: result.schema,
            rows: result.rows,
        })
    }
}

/// One output column.
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Column {
    /// User-visible name.
    pub name: String,
    /// Spark type name such as `integer` or `array<int>`.
    #[serde(rename = "type")]
    pub data_type: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_covers_both_ansi_modes() -> serde_json::Result<()> {
        let suite = registered_queries()?;
        assert_eq!(suite.spark_version, "4.2.0");
        assert_eq!(suite.timezone, "UTC");
        assert_eq!(
            suite.tables.keys().collect::<Vec<_>>(),
            ["active", "customers"]
        );
        let mut modes = [BTreeMap::new(), BTreeMap::new()];
        for case in &suite.cases {
            let queries = &mut modes[usize::from(case.ansi)];
            assert!(queries.insert(&case.id, &case.sql).is_none());
            assert!(
                case.expected
                    .rows
                    .iter()
                    .all(|row| row.len() == case.expected.schema.len())
            );
        }
        assert_eq!(modes[0].len(), 12);
        assert_eq!(modes[0], modes[1]);
        Ok(())
    }

    #[test]
    fn apache_files_keep_statement_order_and_spark_error_conditions() -> std::io::Result<()> {
        for &version in SparkVersion::ALL {
            check_apache(version)?;
        }
        Ok(())
    }

    fn check_apache(version: SparkVersion) -> std::io::Result<()> {
        let suite = version.apache_queries()?;
        assert_eq!(suite.spark_version, version.as_str());
        assert_eq!(suite.timezone, "UTC");
        assert!(suite.tables.is_empty());
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("fixtures/references")
            .join(version.as_str());
        let snapshot: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("apache-inventory.json"))?)?;
        assert_eq!(snapshot["spark_version"], version.as_str());
        let mut ids = Vec::new();
        let mut expected_errors = 0;
        for file in std::fs::read_to_string(root.join("apache-files.txt"))?.lines() {
            let entry = &snapshot["files"][file];
            expected_errors += entry["expected_errors"].as_u64().unwrap();
            let blocks = entry.get("read_only_blocks").unwrap_or(&entry["blocks"]);
            for i in 1..=blocks.as_u64().unwrap() {
                if !entry["setup"]
                    .as_array()
                    .is_some_and(|setup| setup.contains(&i.into()))
                {
                    ids.push(format!("{file}#{i}"));
                }
            }
        }
        assert_eq!(ids.len(), suite.cases.len());
        let mut errors = 0;
        for (case, id) in suite.cases.iter().zip(ids) {
            let verb = case
                .sql
                .split_whitespace()
                .next()
                .unwrap()
                .to_ascii_uppercase();
            assert!(matches!(verb.as_str(), "SELECT" | "WITH" | "VALUES"));
            assert_eq!(case.id, id);
            assert!(case.ansi);
            match &case.expected {
                Outcome::Unsupported { .. }
                | Outcome::InputError { .. }
                | Outcome::EngineError { .. }
                | Outcome::Timeout { .. }
                | Outcome::RunnerError { .. } => {
                    panic!("invalid reference outcome")
                }
                Outcome::Success { result } => {
                    assert!(!result.schema.is_empty());
                    assert!(
                        result
                            .rows
                            .iter()
                            .all(|row| row.len() == result.schema.len())
                    );
                }
                Outcome::Failure { error, types } => {
                    assert!(!error.is_empty() && types.is_empty());
                    errors += 1;
                }
            }
        }
        assert_eq!(errors, expected_errors);
        Ok(())
    }

    #[test]
    fn identical_rows_can_have_different_spark_types() -> serde_json::Result<()> {
        let result = |ty: &str| {
            serde_json::from_value::<QueryResult>(serde_json::json!({
                "schema": [{"name": "v", "type": ty}],
                "rows": [[null]]
            }))
        };
        assert_ne!(result("integer")?, result("long")?);
        assert_ne!(result("decimal(10,2)")?, result("decimal(20,2)")?);
        Ok(())
    }
}
