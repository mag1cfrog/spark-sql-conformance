//! Exercise the public API from a caller with its own session and executor.
use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};

use pollster::block_on;
use serde_json::json;
use spark_sql_conformance::{
    Column, Observation, Outcome, Query, QueryResult, TypedRows, apache_queries,
    documented_examples, registered_queries,
};

fn empty_sum(ansi: bool) -> Outcome<QueryResult> {
    // Simulate an engine that only gets the ANSI result type wrong.
    Outcome::Success {
        result: QueryResult {
            schema: vec![
                Column {
                    name: "n".into(),
                    data_type: "long".into(),
                },
                Column {
                    name: "total".into(),
                    data_type: if ansi { "integer" } else { "long" }.into(),
                },
            ],
            rows: vec![vec![Some("0".into()), None]],
        },
    }
}

#[test]
fn same_report_for_borrowed_session_and_reordered_batch() -> Result<(), Box<dyn Error>> {
    let mut suite = registered_queries()?;
    suite.cases.retain(|case| case.id == "empty_rollup");
    let mut calls = Vec::new();
    let report = block_on(suite.run_async(async |q| {
        calls.push(q.ansi);
        std::future::ready(()).await;
        assert!(q.sql.contains("sum(id)"));
        Ok::<_, &'static str>(empty_sum(q.ansi))
    }))?;
    assert_eq!(calls, [false, true]);
    assert_eq!((report.passed(), report.total()), (1, 2));
    assert!(!report.is_success());
    assert_eq!(report.failures()[0].id, "empty_rollup");
    assert!(report.failures()[0].ansi);
    assert!(report.failures()[0].reason.contains("integer"));

    let batch = [true, false].map(|ansi| Observation {
        id: "empty_rollup".into(),
        ansi,
        outcome: empty_sum(ansi),
        window_us: None,
    });
    assert_eq!(
        report,
        suite.check_batch(&batch, UNIX_EPOCH, SystemTime::now())?
    );
    Ok(())
}

#[test]
fn sql_errors_are_checked_and_infrastructure_errors_propagate() -> Result<(), Box<dyn Error>> {
    let mut suite = apache_queries()?;
    suite.cases.retain(|case| case.id == "try_element_at.sql#1");
    let execute = |q: Query<'_>| {
        assert!(q.ansi && q.sql.ends_with(", 0)"));
        Ok::<_, &'static str>(Outcome::Failure {
            error: "INVALID_INDEX_OF_ZERO".into(),
            types: vec![],
        })
    };
    let report = suite.run(execute)?;
    assert!(report.is_success());
    assert_eq!(report.passed(), 1);
    for (error, matched) in [
        ("[INVALID_INDEX_OF_ZERO] zero index", true),
        ("[OTHER] [INVALID_INDEX_OF_ZERO]", false),
        ("SQL contains [INVALID_INDEX_OF_ZERO]", false),
        ("[invalid_index_of_zero]", false),
    ] {
        let report = suite.run(|_| {
            Ok::<_, &'static str>(Outcome::Failure {
                error: error.into(),
                types: vec![],
            })
        })?;
        assert_eq!(report.is_success(), matched, "{error}");
    }
    assert_eq!(suite.run(|_| Err("session closed")), Err("session closed"));
    Ok(())
}

#[test]
fn clock_queries_use_the_live_execution_window() -> Result<(), Box<dyn Error>> {
    let mut suite = documented_examples()?;
    suite
        .cases
        .retain(|case| case.id == "scalar.datetime.unix_timestamp/01");
    let report = suite.run(|q| {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        Ok::<_, std::time::SystemTimeError>(Outcome::Success {
            result: TypedRows {
                types: vec![json!("long")],
                rows: vec![vec![json!(if q.ansi { 0 } else { now })]],
            },
        })
    })?;
    assert_eq!((report.passed(), report.total()), (1, 2));
    assert!(report.failures()[0].ansi);
    Ok(())
}
