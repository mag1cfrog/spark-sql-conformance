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
fn failure_kinds_keep_their_0_1_discriminants() {
    use FailureKind::*;
    let original = [
        ValueMismatch,
        TypeMismatch,
        ErrorMismatch,
        Unsupported,
        RunnerError,
    ];
    assert_eq!(original.map(|kind| kind as usize), [0, 1, 2, 3, 4]);
}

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
fn apache_error_types_are_optional_when_the_reference_omits_them() -> TestResult {
    use spark_sql_conformance::{ExecutionError, SparkSuite, SqlResult};

    let id = "try_element_at.sql#1";
    let mut suite = apache_queries()?;
    suite.cases.retain(|case| case.id == id);
    for (condition, passed) in [("INVALID_INDEX_OF_ZERO", 1), ("WRONG_CONDITION", 0)] {
        let legacy = suite.run(|_| {
            Ok::<_, &'static str>(Outcome::Failure {
                error: condition.into(),
                types: vec![json!("integer")],
            })
        })?;
        let shared = SparkSuite::apache().with_case(id).run::<SqlResult>(|_| {
            Err(ExecutionError::sql(condition).with_types([json!("integer")]))
        })?;
        assert_eq!(legacy.passed(), passed);
        assert_eq!(legacy.summary(), *shared.summary());
    }
    // A reference that actually records types still requires them.
    let Outcome::Failure { types, .. } = &mut suite.cases[0].expected else {
        panic!("expected an Apache SQL error")
    };
    types.push(json!("integer"));
    let mismatch = suite.run(|_| {
        Ok::<_, &'static str>(Outcome::Failure {
            error: "INVALID_INDEX_OF_ZERO".into(),
            types: vec![json!("long")],
        })
    })?;
    assert_eq!(mismatch.summary().type_mismatch, 1);
    Ok(())
}

#[test]
fn an_entry_with_two_different_outcomes_is_invalid() {
    let entry = json!({"id":"x","ansi":false,"unsupported":"feature","error":"OTHER"});
    assert!(serde_json::from_value::<Observation<QueryResult>>(entry).is_err());
}

#[test]
fn reports_only_the_first_different_cell_after_canonicalization() -> TestResult {
    let suite: Suite<Outcome<TypedRows>> = serde_json::from_value(json!({
        "spark_version":"4.2.0","timezone":"UTC","tables":{},
        "cases":[{"id":"rows","ansi":true,"sql":"SELECT a,b FROM t",
            "result":{"types":["integer","string"],"rows":[[2,"right"],[1,"same"]]}}]
    }))?;
    let check = |rows: serde_json::Value| {
        suite.run(|_| {
            Ok::<_, serde_json::Error>(Outcome::Success {
                result: TypedRows {
                    types: vec![json!("integer"), json!("string")],
                    rows: serde_json::from_value(rows.clone())?,
                },
            })
        })
    };
    let report = check(json!([[1, "same"], [2, null]]))?;
    assert_eq!(
        report.failures()[0].reason,
        "after sorting, row 2, column 2 expected \"right\", got null"
    );
    let report = check(json!([[2, "right"], [1]]))?;
    assert_eq!(report.failures()[0].reason, "row 2 expected 2 cells, got 1");
    assert!(check(json!([[1, "same"], [2, "right"]]))?.is_success());
    Ok(())
}

#[test]
fn distinguishes_missing_timing_from_a_stale_value() -> TestResult {
    let mut suite = spark_sql_conformance::documented_examples()?;
    suite
        .cases
        .retain(|c| c.id == "scalar.datetime.unix_timestamp/01");
    let observations = [false, true].map(|ansi| Observation {
        id: "scalar.datetime.unix_timestamp/01".into(),
        ansi,
        window_us: ansi.then_some([1_000_000, 2_000_000]),
        outcome: Outcome::Success {
            result: TypedRows {
                types: vec![json!("long")],
                rows: vec![vec![json!(0)]],
            },
        },
    });
    let report = suite.check_batch(&observations, UNIX_EPOCH, SystemTime::now())?;
    assert_eq!(report.summary().runner_error, 1);
    assert_eq!(report.summary().value_mismatch, 1);
    assert_eq!(
        report.failures()[0].reason,
        "clock query requires window_us"
    );
    assert!(
        report.failures()[1]
            .reason
            .contains("window_us [1000000, 2000000], got 0")
    );
    Ok(())
}

#[test]
fn stored_reports_must_be_internally_consistent() -> TestResult {
    let mut suite = registered_queries()?;
    suite.cases.truncate(3);
    let report = suite.run(|_| {
        Ok::<_, &'static str>(Outcome::Unsupported {
            reason: "unavailable".into(),
        })
    })?;
    let saved = serde_json::to_value(&report)?;
    let decoded: spark_sql_conformance::Report = serde_json::from_value(saved.clone())?;
    assert_eq!(decoded, report);
    for (field, value) in [
        ("passed", json!(1)),
        ("total", json!(2)),
        ("unsupported", json!(2)),
        ("compatibility_percent", json!(1.0)),
    ] {
        let mut bad = saved.clone();
        bad["summary"][field] = value;
        assert!(serde_json::from_value::<spark_sql_conformance::Report>(bad).is_err());
    }
    let mut duplicate = saved;
    duplicate["failures"][1] = duplicate["failures"][0].clone();
    assert!(serde_json::from_value::<spark_sql_conformance::Report>(duplicate).is_err());
    Ok(())
}

#[test]
fn summary_only_scoring_has_the_same_scores_failures_and_baseline() -> TestResult {
    use spark_sql_conformance::{InputMode, Profile, RunReport, SuiteReport};

    let now = SystemTime::now();
    let suite = registered_queries()?;
    let first = &suite.cases[0];
    let mut result = json!(first.expected);
    result["schema"][0]["name"] = json!("renamed");
    let observations = [Observation {
        id: first.id.clone(),
        ansi: first.ansi,
        window_us: None,
        outcome: Outcome::Success {
            result: serde_json::from_value::<QueryResult>(result)?,
        },
    }];
    for profile in [Profile::Full, Profile::Schema, Profile::Data] {
        let check = |details| {
            let score = if details {
                SuiteReport::check
            } else {
                SuiteReport::check_summary
            };
            RunReport::from_suites(vec![score(
                "registered",
                registered_queries()?,
                profile,
                InputMode::Sql,
                &observations,
                now..=now,
            )?])
        };
        let full = check(true)?;
        let compact = check(false)?;
        assert_eq!(json!(full), json!(compact));
        assert_eq!(compact.row_comparison().column_names_only, 1);
        let cases = |run: &RunReport| -> serde_json::Value {
            let html = run.to_html();
            let payload = html
                .split_once(r#"id="report">"#)
                .unwrap()
                .1
                .split_once("</script>")
                .unwrap()
                .0;
            let mut report: serde_json::Value = serde_json::from_str(payload).unwrap();
            report["suites"][0]["cases"].take()
        };
        assert_eq!(cases(&full).as_array().unwrap().len(), suite.cases.len());
        assert_eq!(cases(&compact), json!([]));
    }
    Ok(())
}
