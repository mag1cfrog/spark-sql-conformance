//! Spark SQL queries and answers captured from Apache Spark 4.2.0.
//!
//! Use [Suite::run] or [Suite::run_async] with an existing session. Configure
//! the time zone and register the inputs before the run. The callback gets
//! the SQL, case ID and ANSI setting. The library checks each answer.
//!
//! ```
//! use spark_sql_conformance::{Outcome, Query, QueryResult, registered_queries};
//! use std::error::Error;
//!
//! fn check(
//!     mut register_view: impl FnMut(&str, &str),
//!     execute: impl FnMut(Query<'_>) -> Result<Outcome<QueryResult>, Box<dyn Error>>,
//! ) -> Result<(), Box<dyn Error>> {
//!     let suite = registered_queries()?;
//!     assert_eq!(suite.timezone, "UTC"); // Use a UTC session.
//!     for (name, sql) in &suite.tables {
//!         register_view(name, sql);
//!     }
//!     let report = suite.run(execute)?;
//!     assert!(report.is_success(), "{:?}", report.failures());
//!     Ok(())
//! }
//! ```
//!
//! Enable the optional `arrow` feature if your session returns Arrow 58
//! record batches. Use `Outcome::from_batch` for one batch or
//! `Outcome::from_arrow` for a schema and any number of batches.
//!
//! To replay with the [Apache DataFusion Spark runner](https://github.com/apache/datafusion-spark/tree/main/crates/sqllogictest/scripts),
//! run `cargo run -p spark-sql-conformance --example export_slt > analytics.slt`.
//! Its type letters collapse integer widths and decimal precisions. The Rust
//! comparison retains exact types and column names.
//!
//! With Java and uv available, run all suites on PySpark 4.2.0 from `conformance/`.
//!
//! ```sh
//! cargo run --locked -- --suite all uv run --script adapters/run_pyspark.py
//! ```
//!
//! Choose `--suite apache` for [apache_queries], `--suite documented` for
//! [documented_examples] or `--suite registered` (the default) for
//! [registered_queries]. Each suite starts a fresh adapter.
//! To test another engine, replace `uv run --script adapters/run_pyspark.py`
//! with its command. Read one JSON object from stdin with `spark_version`,
//! `timezone`, `tables`, and an array of `cases` containing only `id`, `ansi`
//! and `sql`. Write a JSON array to stdout with one entry per case in any
//! order. Send logs to stderr. Missing, duplicate and extra entries fail the run.
//!
//! Registered queries expect ordered rows of text or null and a named schema.
//! Any error fails the case.
//!
//! ```json
//! [
//!   {"id":"example","ansi":false,"result":{"schema":[{"name":"v","type":"long"}],"rows":[["1"],[null]]}}
//! ]
//! ```
//!
//! For `"suite":"apache"`, use the registered result format with lowercase
//! boolean text. If Spark rejects the query, return the error condition
//! instead of a result, e.g. `{"id":"try_element_at.sql#1","ansi":true,"error":"INVALID_INDEX_OF_ZERO"}`.
//!
//! When the request includes `"suite":"documented"`, return [TypedRows] or
//! the exact Spark error condition. Include any types resolved before an
//! execution error. Clock queries require `window_us` with the query's UTC
//! start and end times in microseconds since the Unix epoch.
//!
//! ```json
//! [
//!   {"id":"example","ansi":false,"result":{"types":["long"],"rows":[[1],[null]]}},
//!   {"id":"example","ansi":true,"error":"ARITHMETIC_OVERFLOW","types":["long"]}
//! ]
//! ```

#[cfg(feature = "arrow")]
mod arrow;
mod documented;
mod report;
mod runner;

#[cfg(feature = "arrow")]
pub use arrow::FromArrow;
pub use documented::{TypedRows, documented_examples};
pub use report::{Failure, FailureKind, Report, Summary};
pub use runner::{Expectation, Observation, Outcome, Query};

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Load the two input tables and Spark 4.2.0 results without starting Spark.
pub fn registered_queries() -> serde_json::Result<Suite> {
    serde_json::from_str(include_str!("../fixtures/registered-queries.json"))
}

/// Standalone queries from Apache Spark v4.2.0's SQLQueryTestSuite.
/// Each ID gives the file name and one-based statement number.
/// Reproduce with `python3 fixtures/import_apache.py PATH_TO_SQL_TESTS --check`.
pub fn apache_queries() -> serde_json::Result<Suite<Outcome<QueryResult>>> {
    serde_json::from_str(include_str!("../fixtures/apache.json"))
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

/// One read-only query. The pair (id, ansi) identifies an observation.
#[derive(Debug, Deserialize)]
pub struct Case<T = QueryResult> {
    /// Stable query name across ANSI settings.
    pub id: String,
    /// Value of spark.sql.ansi.enabled.
    pub ansi: bool,
    /// SQL to submit unchanged.
    pub sql: String,
    /// Spark reference answer for this query and ANSI mode.
    #[serde(flatten)]
    pub expected: T,
}

/// Compare columns and rows in order, preserving duplicate rows.
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct QueryResult {
    /// Executed names and SQL types, excluding nullability and metadata.
    pub schema: Vec<Column>,
    /// Non-null cells use Spark's captured text, including decimal scale.
    /// SQL NULL is None, distinct from the string "NULL".
    pub rows: Vec<Vec<Option<String>>>,
}

/// One scalar output column.
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Column {
    /// User-visible name.
    pub name: String,
    /// Spark JSON type name, e.g. "integer", "long" or "decimal(20,2)".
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
    fn apache_files_keep_statement_order_and_spark_error_conditions() -> serde_json::Result<()> {
        let suite = apache_queries()?;
        assert_eq!(suite.spark_version, "4.2.0");
        assert_eq!(suite.timezone, "UTC");
        assert!(suite.tables.is_empty());
        let mut files = BTreeMap::new();
        let mut errors = 0;
        for case in &suite.cases {
            let (file, _) = case.id.split_once('#').unwrap_or_default();
            let index = files.entry(file).or_insert(0);
            *index += 1;
            assert_eq!(case.id, format!("{file}#{index}"));
            assert!(case.ansi);
            match &case.expected {
                Outcome::Unsupported { .. } | Outcome::RunnerError { .. } => {
                    panic!("invalid reference outcome")
                }
                Outcome::Success { result } => {
                    assert_eq!(result.rows.len(), 1);
                    assert_eq!(result.rows[0].len(), result.schema.len());
                }
                Outcome::Failure { error, types } => {
                    assert!(!error.is_empty() && types.is_empty());
                    errors += 1;
                }
            }
        }
        assert_eq!((files.len(), suite.cases.len(), errors), (9, 223, 35));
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
