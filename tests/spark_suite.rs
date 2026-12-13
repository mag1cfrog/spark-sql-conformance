use std::io;

use serde_json::{Value, json};
use spark_sql_conformance::{
    ExecutionError, FailureKind, Profile, SparkSuite, SqlResult, registered_queries,
};

fn empty_rollup() -> SqlResult {
    SqlResult {
        names: vec!["n".into(), "total".into()],
        types: vec![json!("long"), json!("long")],
        rows: vec![vec![json!(0), Value::Null]],
    }
}

#[test]
fn no_engine_call_or_false_green_for_an_empty_selection() {
    for selection in [
        SparkSuite::all().with_case("unknown"),
        SparkSuite::apache()
            .with_case("try_aggregates.sql#11")
            .with_profile(Profile::Data),
        SparkSuite::apache().with_ansi(false),
    ] {
        let result = selection.run::<SqlResult>(|_| panic!("no selected queries"));
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::InvalidInput);
    }
    let mut suite = registered_queries().unwrap();
    suite.cases.clear();
    let report = suite.run::<()>(|_| unreachable!()).unwrap();
    assert!(!report.is_success());
}

#[test]
fn one_async_executor_runs_all_collections_in_one_pass() -> io::Result<()> {
    let mut calls = 0;
    let mut active = vec![];
    let mut last_ansi = None;
    let mut cleared = false;
    let report = pollster::block_on(SparkSuite::all().with_profile(Profile::Data).run_async(
        async |case| {
            calls += 1;
            assert_eq!(case.timezone(), "UTC");
            if case.reset_session() {
                cleared |= !active.is_empty() && case.tables().is_empty();
                active = case.tables().to_vec();
                last_ansi = Some(case.ansi());
            }
            assert_eq!(case.tables(), active);
            assert_eq!(last_ansi, Some(case.ansi()));
            match case.id() {
                "empty_rollup" => {
                    assert_eq!(
                        active.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
                        ["active", "customers"]
                    );
                    Ok(empty_rollup())
                }
                "scalar.math.hex/01" => {
                    assert!(active.is_empty());
                    assert_eq!(case.sql(), "SELECT hex(17)");
                    Ok(SqlResult {
                        names: vec!["hex".into()],
                        types: vec![json!("string")],
                        rows: vec![vec![json!("11")]],
                    })
                }
                "ceil-floor-with-scale-param.sql#1" => Ok(SqlResult {
                    names: vec!["other".into()],
                    types: vec![json!("decimal(2,0)")],
                    rows: vec![vec![json!("3")]],
                }),
                _ => Err(ExecutionError::unsupported("missing function")),
            }
        },
    ))?;
    assert!(cleared);
    assert_eq!(calls, 7593);
    assert_eq!(
        report
            .suites()
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        ["registered", "documented", "apache", "regressions"]
    );
    assert_eq!(report.summary().passed, 5);
    assert_eq!(report.summary().unsupported, 7588);
    assert_eq!(report.row_comparison().data_passed, 5);
    assert_eq!(report.row_comparison().schema_passed, 4);
    assert_eq!(report.row_comparison().column_names_only, 1);
    Ok(())
}

#[test]
fn failed_setup_only_blocks_its_own_group() -> io::Result<()> {
    let mut setups = 0;
    let mut calls = 0;
    let report = SparkSuite::registered().run(|case| {
        calls += 1;
        if case.reset_session() {
            setups += 1;
        }
        if !case.ansi() {
            return Err(ExecutionError::setup("table failed"));
        }
        Ok(empty_rollup())
    })?;
    assert_eq!((setups, calls), (2, 13));
    let groups = &report.suites()[0].setup_failures;
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].affected_cases, 12);
    assert_eq!(report.summary().runner_error, 12);
    assert_eq!(report.summary().total, 24);
    assert_eq!(report.summary().passed, 1);
    Ok(())
}

#[test]
fn normalized_conditions_keep_raw_errors_and_only_sql_errors_can_pass() -> io::Result<()> {
    let probe = || SparkSuite::apache().with_case("try_aggregates.sql#11");
    for error in [
        ExecutionError::sql("[DIVIDE_BY_ZERO] actual </script>"),
        ExecutionError::condition("DIVIDE_BY_ZERO", "actual </script>"),
    ] {
        let mut error = Some(error);
        let report = probe().run::<SqlResult>(|_| Err(error.take().unwrap()))?;
        assert!(report.is_success());
        let diagnostic = &report.suites()[0].sql_diagnostics[0];
        assert!(diagnostic.message.ends_with("actual </script>"));
        assert_eq!(diagnostic.condition, "DIVIDE_BY_ZERO");
        let html = report.to_html();
        assert!(!html.contains("actual </script>"));
        assert!(html.contains(r"actual \u003c/script>"));
    }
    for code in ["", "  ", "[DIVIDE_BY_ZERO]", "[DIVIDE_BY_ZERO] text"] {
        let report = probe()
            .run::<SqlResult>(|_| Err(ExecutionError::condition(code, "[DIVIDE_BY_ZERO] raw")))?;
        assert_eq!(report.summary().runner_error, 1, "{code:?}");
        assert!(report.suites()[0].sql_diagnostics.is_empty());
    }
    for (error, kind) in [
        (
            ExecutionError::sql("engine mentions [DIVIDE_BY_ZERO] in its SQL"),
            FailureKind::ErrorMismatch,
        ),
        (
            ExecutionError::runner("DIVIDE_BY_ZERO"),
            FailureKind::RunnerError,
        ),
        (
            ExecutionError::unsupported("DIVIDE_BY_ZERO"),
            FailureKind::Unsupported,
        ),
        (
            ExecutionError::setup("DIVIDE_BY_ZERO"),
            FailureKind::RunnerError,
        ),
    ] {
        let mut error = Some(error);
        let report = probe().run::<SqlResult>(|_| Err(error.take().unwrap()))?;
        assert_eq!(report.suites()[0].report.failures()[0].kind, kind);
    }
    let report = probe().run::<SqlResult>(|_| {
        Err(io::Error::other("DIVIDE_BY_ZERO"))?;
        unreachable!()
    })?;
    assert_eq!(report.summary().runner_error, 1);
    Ok(())
}

#[test]
fn documented_execution_errors_require_the_planned_types() -> io::Result<()> {
    for (t, passed) in [("void", 2), ("integer", 0)] {
        let report = SparkSuite::documented()
            .with_case("scalar.misc.raise_error/ordinary-01")
            .run::<SqlResult>(|_| {
                Err(ExecutionError::condition("USER_RAISED_EXCEPTION", "test")
                    .with_types([json!(t)]))
            })?;
        assert_eq!(report.summary().passed, passed);
    }
    let unplanned = SparkSuite::documented()
        .with_case("aggregate.aggregate.measure/01")
        .with_ansi(false)
        .run::<SqlResult>(|_| {
            Err(ExecutionError::sql("TABLE_OR_VIEW_NOT_FOUND").with_types([json!("integer")]))
        })?;
    assert_eq!(unplanned.summary().type_mismatch, 1);
    Ok(())
}

#[test]
fn conversion_failure_does_not_end_the_run() -> io::Result<()> {
    let report = SparkSuite::registered()
        .with_case("empty_rollup")
        .run(|case| {
            let mut result = empty_rollup();
            if !case.ansi() {
                result.rows[0].pop();
            }
            Ok(result)
        })?;
    assert_eq!(report.summary().runner_error, 1);
    assert_eq!(report.summary().passed, 1);
    Ok(())
}

#[test]
fn compact_baseline_and_detailed_html_share_the_same_verdict() -> io::Result<()> {
    let report = SparkSuite::all()
        .with_case("empty_rollup")
        .with_ansi(true)
        .run(|_| Ok(empty_rollup()))?;
    let base = std::env::temp_dir().join(format!("spark-sql-run-{}", std::process::id()));
    let json = base.with_extension("json");
    let html = base.with_extension("html");
    report.write_json(&json)?;
    report.write_html(&html)?;
    let compact: Value = serde_json::from_slice(&std::fs::read(&json)?)?;
    let body = std::fs::read_to_string(&html)?;
    std::fs::remove_file(json)?;
    std::fs::remove_file(html)?;
    let detailed: Value = serde_json::from_str(
        body.split_once("id=\"report\">")
            .unwrap()
            .1
            .split_once("</script>")
            .unwrap()
            .0,
    )?;
    assert_eq!(compact["summary"], detailed["summary"]);
    assert_eq!(
        compact["suites"][0]["suite_sha256"],
        detailed["suites"][0]["suite_sha256"]
    );
    assert!(compact["suites"][0].get("cases").is_none());
    assert_eq!(detailed["suites"][0]["cases"][0]["id"], "empty_rollup");
    assert!(detailed["suites"][0]["tables"]["customers"].is_string());
    assert!(report.is_success());
    Ok(())
}

#[cfg(feature = "arrow")]
#[test]
fn arrow_callback_never_selects_a_reference_format() -> io::Result<()> {
    use arrow_array::{ArrayRef, RecordBatch, StringArray};
    use spark_sql_conformance::arrow_result;
    use std::sync::Arc;
    let batch =
        RecordBatch::try_from_iter([("hex", Arc::new(StringArray::from(vec!["11"])) as ArrayRef)])
            .unwrap();
    let report = pollster::block_on(
        SparkSuite::all()
            .with_case("scalar.math.hex/01")
            .run_async(async |_| Ok(arrow_result!(arrow_ipc, batch.schema(), [&batch])?)),
    )?;
    assert_eq!(report.summary().passed, 2);
    Ok(())
}

#[test]
fn unexecuted_query_cannot_match_the_expected_sql_error() -> io::Result<()> {
    let register = |_: &str| Err::<(), _>("[PARSE_SYNTAX_ERROR] view definition");
    let mut executed = false;
    let report = SparkSuite::apache()
        .with_case("bitwise.sql#36")
        .run(|case| {
            assert!(case.reset_session() && !case.tables().is_empty());
            register(&case.tables()[0].sql).map_err(ExecutionError::setup)?;
            executed = true;
            Ok(empty_rollup())
        })?;
    assert!(!executed);
    assert_eq!(report.summary().passed, 0);
    assert_eq!(report.summary().runner_error, 1);
    assert_eq!(report.suites()[0].setup_failures.len(), 1);
    let invalid = SparkSuite::registered()
        .with_case("empty_rollup")
        .run(|_| Ok(serde_json::from_str::<SqlResult>("bad reply")?))?;
    assert_eq!(invalid.summary().runner_error, 2);
    Ok(())
}

#[test]
fn baseline_identity_applies_the_profile_before_hashing() -> io::Result<()> {
    use spark_sql_conformance::{documented_examples, suite_sha256};
    let all = documented_examples()?;
    let report = SparkSuite::documented()
        .with_profile(Profile::Data)
        .run::<SqlResult>(|_| Err(ExecutionError::unsupported("skipped")))?;
    assert_eq!(
        report.suites()[0].suite_sha256,
        suite_sha256(&all, Profile::Data)?
    );
    Ok(())
}

#[test]
fn clock_queries_exclude_setup_time_and_require_execution() -> io::Result<()> {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    let clock = || {
        let us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros();
        let time = format!(
            "{:02}:{:02}:{:02}.{:06}",
            us / 3_600_000_000 % 24,
            us / 60_000_000 % 60,
            us / 1_000_000 % 60,
            us % 1_000_000
        );
        SqlResult {
            names: vec!["time".into()],
            types: vec![json!("time(6)")],
            rows: vec![vec![json!(time)]],
        }
    };
    let suite = SparkSuite::documented()
        .with_case("scalar.datetime.current_time/01")
        .with_ansi(true);
    let stale = suite.run(|case| {
        let cached = clock();
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(case.sql(), "SELECT current_time()");
        Ok(cached)
    })?;
    assert_eq!(stale.summary().value_mismatch, 1);
    let current = suite.run(|case| {
        let _ = case.sql();
        let result = clock();
        case.finish_query();
        Ok(result)
    })?;
    assert!(current.is_success());
    let missing = suite.run(|_| Ok(clock()))?;
    assert_eq!(missing.summary().runner_error, 1);
    Ok(())
}

#[test]
fn input_rejection_blocks_one_group_without_hiding_runner_errors() -> io::Result<()> {
    let mut calls = 0;
    let report = SparkSuite::registered().run::<SqlResult>(|case| {
        calls += 1;
        assert!(case.reset_session());
        if case.ansi() {
            Err(ExecutionError::setup("missing connection"))
        } else {
            Err(ExecutionError::input("view syntax rejected"))
        }
    })?;
    assert_eq!(calls, 2);
    let summary = report.summary();
    assert_eq!((summary.input_error, summary.runner_error), (12, 12));
    assert_eq!(summary.total, 24);
    assert_eq!(report.row_comparison().total, 24);
    assert_eq!(report.row_comparison().data_passed, 0);
    assert_eq!(report.suites()[0].setup_failures.len(), 2);
    let round_trip: spark_sql_conformance::Report =
        serde_json::from_value(json!(report.suites()[0].report))?;
    assert_eq!(round_trip.summary(), *summary);
    Ok(())
}

#[test]
fn caught_panics_and_timeouts_reset_even_with_unchanged_views() -> io::Result<()> {
    use std::time::Duration;
    let mut resets = Vec::new();
    let report = pollster::block_on(
        SparkSuite::registered()
            .with_ansi(false)
            .with_panic_isolation()
            .with_timeout(Duration::from_millis(50))
            .run_async::<SqlResult>(async |case| {
                resets.push(case.reset_session());
                match resets.len() {
                    1 => panic!("capacity overflow"),
                    2 => std::future::pending().await,
                    3 => Err(ExecutionError::engine("engine stopped")),
                    _ => Err(ExecutionError::unsupported("skipped")),
                }
            }),
    )?;
    assert_eq!(resets.len(), 12);
    assert_eq!(&resets[..5], &[true, true, true, true, false]);
    let s = report.summary();
    assert_eq!(
        (s.engine_error, s.timeout, s.runner_error, s.unsupported),
        (2, 1, 0, 9)
    );
    assert!(s.has_execution_errors());
    let failures = report.suites()[0].report.failures();
    assert!(failures[0].reason.contains("capacity overflow"));
    assert_eq!(failures[1].kind, FailureKind::Timeout);
    Ok(())
}

#[test]
fn an_expired_callback_does_not_resume_after_setup() -> io::Result<()> {
    use std::future::poll_fn;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    let limit = Duration::from_millis(100);
    let suite = SparkSuite::registered()
        .with_case("empty_rollup")
        .with_ansi(false)
        .with_timeout(limit);
    let mut started = false;
    let mut run = Box::pin(suite.run_async(async |_| {
        let mut pending = true;
        poll_fn(|cx| {
            if std::mem::take(&mut pending) {
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        started = true;
        Ok(empty_rollup())
    }));
    // The executor is busy until both setup and the timeout are ready.
    assert!(
        run.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    std::thread::sleep(limit);
    let report = pollster::block_on(run)?;
    assert!(!started);
    assert_eq!(report.summary().timeout, 1);
    Ok(())
}

#[test]
fn late_blocking_results_fail_and_default_panics_propagate() -> io::Result<()> {
    use std::time::Duration;
    let probe = || {
        SparkSuite::registered()
            .with_case("empty_rollup")
            .with_ansi(true)
    };
    let report = probe().with_timeout(Duration::from_millis(1)).run(|_| {
        std::thread::sleep(Duration::from_millis(4));
        Ok(empty_rollup())
    })?;
    assert_eq!(report.summary().timeout, 1);
    assert!(std::panic::catch_unwind(|| probe().run::<SqlResult>(|_| panic!("default"))).is_err());
    Ok(())
}

#[test]
fn regression_decimals_match_across_renderers_without_losing_scale() -> io::Result<()> {
    let check = |value: &str| {
        SparkSuite::regressions()
            .with_case("regression.decimal-rounding/underflow")
            .run(|_| {
                Ok(SqlResult {
                    names: vec!["result".into(), "try_result".into()],
                    types: vec![json!("decimal(38,16)"); 2],
                    rows: vec![vec![json!(value); 2]],
                })
            })
    };
    assert_eq!(check("0E-16")?.summary().passed, 2);
    assert_eq!(check("1E-16")?.summary().value_mismatch, 2);
    assert_eq!(check("0E-15")?.summary().passed, 0);
    Ok(())
}
