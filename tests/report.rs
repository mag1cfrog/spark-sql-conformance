//! Compare recoverable errors, SQL errors and query results through the public API.
use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::json;
use spark_sql_conformance::{
    FailureKind, Observation, Outcome, QueryResult, Suite, Summary, TypedRows, apache_queries,
    registered_queries,
};

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn mixed_batch_counts_every_case_once_in_suite_order() -> TestResult {
    let mut suite = registered_queries()?;
    suite.cases.truncate(8);
    let mut observations = Vec::new();
    for (i, case) in suite.cases.iter().enumerate() {
        let outcome = match i {
            0 => json!({"unsupported":"window frame"}),
            1 => json!({"runner_error":"conversion failed"}),
            2 => continue,
            3 => json!({"error":"UNSUPPORTED_FEATURE"}),
            4 => json!({"result":{"schema":[],"rows":[]}}),
            _ => {
                let mut answer = serde_json::to_value(&case.expected)?;
                if i == 5 {
                    answer["rows"] = json!([]);
                }
                json!({"result":answer})
            }
        };
        observations.push(Observation {
            id: case.id.clone(),
            ansi: case.ansi,
            window_us: None,
            outcome: serde_json::from_value::<Outcome<QueryResult>>(outcome)?,
        });
    }
    observations.reverse();
    let reply = serde_json::to_vec(&observations)?;
    let decoded: Vec<Observation<QueryResult>> = serde_json::from_slice(&reply)?;
    let report = suite.check_batch(&decoded, UNIX_EPOCH, SystemTime::now())?;
    assert_eq!((report.total(), report.passed()), (8, 2));
    assert!(!report.is_success());
    let json = serde_json::to_value(&report)?;
    assert_eq!(
        json["summary"],
        json!({
            "total":8, "passed":2, "compatibility_percent":25.0,
            "value_mismatch":1, "type_mismatch":1, "error_mismatch":1,
            "unsupported":1, "runner_error":2
        })
    );
    let failures = json["failures"].as_array().ok_or("missing failures")?;
    assert_eq!(failures.len(), 6);
    for (index, kind) in [
        "unsupported",
        "runner_error",
        "runner_error",
        "error_mismatch",
        "type_mismatch",
        "value_mismatch",
    ]
    .iter()
    .enumerate()
    {
        let case = &suite.cases[index];
        assert_eq!(failures[index]["id"], case.id);
        assert_eq!(failures[index]["ansi"], case.ansi);
        assert_eq!(failures[index]["kind"], *kind);
    }
    assert_eq!(failures[0]["reason"], "window frame");
    assert_eq!(failures[2]["reason"], "missing result");
    Ok(())
}

#[test]
fn recoverable_problems_continue_and_never_match_an_expected_sql_error() -> TestResult {
    let mut suite = apache_queries()?;
    suite
        .cases
        .retain(|case| matches!(case.expected, Outcome::Failure { .. }));
    suite.cases.truncate(3);
    let mut index = 0;
    let report = suite.run(|_| {
        index += 1;
        Ok::<_, &'static str>(match index {
            1 => Outcome::Unsupported {
                reason: "not available".into(),
            },
            2 => Outcome::RunnerError {
                reason: "timeout".into(),
            },
            _ => Outcome::Failure {
                error: "WRONG_CONDITION".into(),
                types: vec![],
            },
        })
    })?;
    let counts = report.summary();
    assert_eq!(
        (
            index,
            counts.passed,
            counts.unsupported,
            counts.runner_error,
            counts.error_mismatch
        ),
        (3, 0, 1, 1, 1)
    );
    assert_eq!(counts.compatibility_percent, Some(0.0));
    assert_eq!(suite.run(|_| Err("disconnected")), Err("disconnected"));
    Ok(())
}

#[test]
fn reported_types_matter_for_successes_and_matching_error_conditions() -> TestResult {
    let suite: Suite<Outcome<TypedRows>> = serde_json::from_value(json!({
        "spark_version":"4.2.0","timezone":"UTC","tables":{},
        "cases":[
            {"id":"a","ansi":false,"sql":"SELECT 1","result":{"types":["integer"],"rows":[[1]]}},
            {"id":"b","ansi":true,"sql":"SELECT 1 / 0","error":"DIVIDE_BY_ZERO","types":["double"]}
        ]
    }))?;
    let report = suite.run(|q| {
        Ok::<_, &'static str>(if q.ansi {
            Outcome::Failure {
                error: "DIVIDE_BY_ZERO".into(),
                types: vec![],
            }
        } else {
            Outcome::Success {
                result: TypedRows {
                    types: vec![json!("long")],
                    rows: vec![vec![json!(1)]],
                },
            }
        })
    })?;
    assert_eq!(report.summary().type_mismatch, 2);
    assert_eq!(report.failures()[0].kind, FailureKind::TypeMismatch);
    let mut passing = apache_queries()?;
    passing.cases.retain(|c| c.id == "try_element_at.sql#1");
    let pass = passing.run(|_| {
        Ok::<_, &'static str>(Outcome::Failure {
            error: "INVALID_INDEX_OF_ZERO".into(),
            types: vec![],
        })
    })?;
    let summary = Summary::from_reports([&pass, &report]);
    assert_eq!((summary.passed, summary.total), (1, 3));
    assert_eq!(summary.compatibility_percent, Some(100.0 / 3.0));
    assert_eq!(Summary::from_reports([]).compatibility_percent, None);
    Ok(())
}

#[test]
fn an_entry_with_two_different_outcomes_is_invalid() {
    let entry = json!({"id":"x","ansi":false,"unsupported":"feature","error":"OTHER"});
    assert!(serde_json::from_value::<Observation<QueryResult>>(entry).is_err());
}
