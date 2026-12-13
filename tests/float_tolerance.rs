//! Float bounds apply to returned data across all scorers, never to the schema.
use serde_json::{Value, json};
use spark_sql_conformance::{
    FloatTolerance, InputMode, Observation, Outcome, Profile, QueryResult, Report, RunReport,
    SparkSuite, SparkVersion, SqlResult, Suite, SuiteReport, TypedRows, suite_sha256,
};
use std::{error::Error, time::SystemTime};

type TestResult = Result<(), Box<dyn Error>>;

fn query_result(ty: &str, rows: Value) -> QueryResult {
    serde_json::from_value(json!({"schema":[{"name":"v","type":ty}],"rows":rows})).unwrap()
}

fn suite(ty: &str, rows: Value, unordered: bool) -> Suite {
    serde_json::from_value(json!({
        "spark_version":"4.2.0","timezone":"UTC","tables":{},
        "cases":[{"id":"x","ansi":true,"sql":"SELECT v","unordered":unordered,
                  "schema":[{"name":"v","type":ty}],"rows":rows}]
    }))
    .unwrap()
}

#[test]
fn bounds_are_checked_on_construction_and_deserialization() -> TestResult {
    for invalid in [-1.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
        assert!(FloatTolerance::new(invalid, 0.0).is_err());
        assert!(FloatTolerance::new(0.0, invalid).is_err());
    }
    for raw in [
        json!({"absolute":1.0,"relative":-0.1}),
        json!({"relative":0.1}),
        json!({"absolute":1.0,"relative":0.1,"other":1}),
    ] {
        assert!(serde_json::from_value::<FloatTolerance>(raw).is_err());
    }
    assert_eq!(
        json!(FloatTolerance::new(-0.0, 0.0)?),
        json!(FloatTolerance::default())
    );
    Ok(())
}

#[test]
fn budgets_add_and_scale_from_the_reference_only() -> TestResult {
    let tolerance = FloatTolerance::new(0.25, 0.125)?;
    let check = |a: &str, b: &str| {
        suite("double", json!([[a]]), false)
            .with_profile(Profile::Full.with_float_tolerance(tolerance))
            .run(|_| {
                Ok::<_, String>(Outcome::Success {
                    result: query_result("double", json!([[b]])),
                })
            })
            .unwrap()
            .is_success()
    };
    assert!(check("8", "9.25"));
    assert!(check("-8", "-9.25"));
    assert!(!check("8", "9.375"));
    assert!(check("0", "0.25"));
    assert!(!check("0", "0.2501"));
    for other in ["NaN", "Infinity", "-Infinity", "bad"] {
        assert!(!check("0", other));
        assert!(!check(other, "0"));
    }
    assert!(check("NaN", "NaN"));
    Ok(())
}

#[test]
fn no_coercion_of_other_types_nulls_or_errors() -> TestResult {
    let rules = Profile::Data.with_float_tolerance(FloatTolerance::new(100.0, 1.0)?);
    for (ty, a, b) in [
        ("decimal(3,2)", json!("1.00"), json!("1.01")),
        ("integer", json!("1"), json!("2")),
        ("string", json!("1"), json!("1.1")),
        ("array<double>", json!("[1.0]"), json!("[1.1]")),
        ("double", Value::Null, json!("1")),
        ("float", json!("0"), Value::Null),
    ] {
        let run = suite(ty, json!([[a]]), false)
            .with_profile(rules)
            .run(|_| {
                Ok::<_, String>(Outcome::Success {
                    result: query_result(ty, json!([[b]])),
                })
            })?;
        assert_eq!(run.summary().value_mismatch, 1);
    }
    let data = suite("float", json!([["1"]]), false);
    for outcome in [
        Outcome::Success {
            result: query_result("double", json!([["1"]])),
        },
        Outcome::Failure {
            error: "FAILED".into(),
            types: vec![],
        },
        Outcome::Unsupported {
            reason: "unsupported".into(),
        },
    ] {
        let mut result = Some(outcome);
        assert!(
            !data
                .with_profile(rules)
                .run(|_| Ok::<_, String>(result.take().unwrap()))?
                .is_success()
        );
    }
    Ok(())
}

#[test]
fn unordered_rows_can_reassign_matches_but_cannot_reuse_one() -> TestResult {
    let rules = Profile::Full.with_float_tolerance(FloatTolerance::new(1.0, 0.0)?);
    // Sorted as text, 10 can match 10 or 9, and 11 can only match 10.
    let check = |unordered, actual: Value| {
        suite("double", json!([["10"], ["11"]]), unordered)
            .with_profile(rules)
            .run(|_| {
                Ok::<_, String>(Outcome::Success {
                    result: query_result("double", actual.clone()),
                })
            })
            .unwrap()
            .is_success()
    };
    assert!(check(true, json!([["10"], ["9"]])));
    assert!(!check(false, json!([["10"], ["9"]])));
    assert!(!check(true, json!([["10"], ["13"]])));
    assert!(!check(true, json!([["10"]])));
    assert!(check(true, json!([["10"], ["10"]])));
    Ok(())
}

#[test]
fn documented_floats_use_the_declared_width_and_keep_legacy_hex_strict() -> TestResult {
    let tolerance = FloatTolerance::new(0.0, 1e-7)?;
    let selected =
        || SparkSuite::documented().with_case("scalar.vector.vector_cosine_similarity/01");
    let reply = || SqlResult {
        names: vec!["v".into()],
        types: vec![json!("float")],
        rows: vec![vec![json!(0.9746318459510803)]],
    };
    assert!(!selected().run(|_| Ok(reply()))?.is_success());
    for version in SparkVersion::ALL {
        let run = pollster::block_on(
            selected()
                .with_spark_version(*version)
                .with_float_tolerance(tolerance)
                .run_async(async |_| Ok(reply())),
        )?;
        assert_eq!(run.summary().passed, 2);
        assert_eq!(
            run.row_comparison().within_tolerance,
            if *version == SparkVersion::V4_2 { 2 } else { 0 }
        );
        assert_eq!(run.float_tolerance(), tolerance);
    }
    let typed: Suite<Outcome<TypedRows>> = serde_json::from_value(json!({
        "spark_version":"4.2.0","timezone":"UTC","tables":{},
        "cases":[{"id":"tiny","ansi":true,"sql":"SELECT 0","result":{"types":["double"],"rows":[["0x0.0p+0"]]}}]
    }))?;
    let tiny = FloatTolerance::new(f64::from_bits(1), 0.0)?;
    for (v, pass) in [
        ("0x0.0000000000001p-1022", true),
        ("0x0.0000000000002p-1022", false),
        ("0x0.0p+1", false),
        ("0.0", false),
        ("inf", false),
        ("nan", false),
        ("0x1.0p+2147483647", false),
    ] {
        let run = typed
            .with_profile(Profile::Data.with_float_tolerance(tiny))
            .run(|_| {
                Ok::<_, String>(Outcome::Success {
                    result: TypedRows {
                        types: vec![json!("double")],
                        rows: vec![vec![json!(v)]],
                    },
                })
            })?;
        assert_eq!(run.is_success(), pass, "{v}");
    }
    Ok(())
}

#[test]
fn names_only_scores_and_hashes_follow_the_same_rules() -> TestResult {
    let tolerance = FloatTolerance::new(0.0, 1e-12)?;
    let input = || suite("double", json!([["240"]]), false);
    let mut renamed = query_result("double", json!([["239.99999999999997"]]));
    renamed.schema[0].name = "other".into();
    let obs = [Observation {
        id: "x".into(),
        ansi: true,
        window_us: None,
        outcome: Outcome::Success { result: renamed },
    }];
    let now = SystemTime::now();
    for profile in [Profile::Data, Profile::Schema, Profile::Full] {
        let rules = profile.with_float_tolerance(tolerance);
        let score = |name, comparison| {
            SuiteReport::check(name, input(), comparison, InputMode::Sql, &obs, now..=now)
        };
        let exact = score("one", profile.into())?;
        let near = score("two", rules)?;
        assert_ne!(exact.suite_sha256, near.suite_sha256);
        assert_eq!(near.suite_sha256, suite_sha256(&input(), rules)?);
        assert_eq!(
            near.report,
            serde_json::from_value::<Report>(json!(near.report))?
        );
        assert_eq!(
            near.report,
            serde_json::from_slice::<Report>(&serde_json::to_vec(&near.report)?)?
        );
        assert!(RunReport::from_suites(vec![exact, near]).is_err());
        let run = RunReport::from_suites(vec![score("one", rules)?])?;
        let rows = run.row_comparison();
        assert_eq!(
            (
                rows.within_tolerance,
                rows.column_names_only,
                rows.data_passed,
                rows.schema_passed
            ),
            (1, 1, 1, 0)
        );
        assert_eq!(run.is_success(), profile == Profile::Data);
        assert!(run.to_html().contains(r#""within_tolerance":true"#));
    }
    Ok(())
}

#[cfg(feature = "arrow")]
#[test]
fn arrow_inputs_keep_tolerance_in_either_builder_order() -> TestResult {
    let tolerance = FloatTolerance::new(0.0, 1e-12)?;
    for build in [
        SparkSuite::apache()
            .with_float_tolerance(tolerance)
            .with_arrow_inputs(),
        SparkSuite::apache()
            .with_arrow_inputs()
            .with_float_tolerance(tolerance),
    ] {
        let run = build.with_case("linear-regression.sql#18").run(|case| {
            assert!(!case.tables().is_empty());
            Ok(SqlResult {
                names: vec!["regr_sxy(y, x)".into()],
                types: vec![json!("double")],
                rows: vec![vec![json!(239.99999999999997)]],
            })
        })?;
        assert!(run.is_success());
        assert_eq!(run.row_comparison().within_tolerance, 1);
    }
    Ok(())
}
