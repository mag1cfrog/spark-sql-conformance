//! The profile controls both selection and comparison on all three Rust entry points.
use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};

use pollster::block_on;
use serde_json::json;
use spark_sql_conformance::{
    FailureKind, Observation, Outcome, Profile, QueryResult, Suite, TypedRows, apache_queries,
    documented_examples, registered_queries,
};

#[test]
fn profiles_select_by_spark_outcome_before_execution() -> Result<(), Box<dyn Error>> {
    let suite = apache_queries()?;
    let docs = documented_examples()?;
    let results = suite
        .cases
        .iter()
        .filter(|c| matches!(c.expected, Outcome::Success { .. }))
        .count();
    for (profile, apache, documented) in [
        (Profile::Full, suite.cases.len(), 2864),
        (Profile::Data, results, 2680),
        (Profile::Schema, results, 2680),
    ] {
        assert_eq!(suite.with_profile(profile).cases().count(), apache);
        assert_eq!(docs.with_profile(profile).cases().count(), documented);
    }
    let mut subset = suite;
    subset.cases.retain(|c| {
        matches!(
            c.id.as_str(),
            "try_element_at.sql#1" | "ceil-floor-with-scale-param.sql#1"
        )
    });
    let view = subset.with_profile(Profile::Data);
    let mut calls = 0;
    let report = block_on(view.run_async(async |q| {
        calls += 1;
        assert_eq!(q.id, "ceil-floor-with-scale-param.sql#1");
        Ok::<_, String>(Outcome::Unsupported {
            reason: "missing".into(),
        })
    }))?;
    assert_eq!(report.profile(), Profile::Data);
    let encoded = serde_json::to_value(&report)?;
    assert_eq!(encoded["profile"], "data");
    assert_eq!(
        serde_json::from_value::<spark_sql_conformance::Report>(encoded)?,
        report
    );
    assert_eq!((calls, report.total(), report.passed()), (1, 1, 0));
    assert_eq!(report.summary().unsupported, 1);
    assert_eq!(
        view.check_batch(&[], UNIX_EPOCH, SystemTime::now())?
            .summary()
            .runner_error,
        1
    );
    let extra = serde_json::from_value(json!({
        "id":"try_element_at.sql#1", "ansi":true, "error":"INVALID_INDEX_OF_ZERO"
    }))?;
    assert!(
        view.check_batch(&[extra], UNIX_EPOCH, SystemTime::now())
            .is_err()
    );
    assert_eq!(subset.cases.len(), 2);
    Ok(())
}

#[test]
fn apache_float_results_match_only_at_the_declared_width() -> Result<(), Box<dyn Error>> {
    let mut suite = apache_queries()?;
    suite
        .cases
        .retain(|case| case.id == "vector-distance.sql#1");
    assert_eq!(suite.cases.len(), 1);
    let check = |value: &str| {
        suite.with_profile(Profile::Data).run(|_| {
            let result = serde_json::from_value(json!({
                "schema":[{"name":"similarity", "type":"float"}],
                "rows":[[value]]
            }))?;
            Ok::<_, serde_json::Error>(Outcome::Success { result })
        })
    };
    assert_eq!(check("0.9746319055557251")?.passed(), 1);
    assert_eq!(check("0.9746318459510803")?.passed(), 0);
    Ok(())
}

#[test]
fn apache_rows_preserve_duplicates_and_nested_order_in_every_profile() -> Result<(), Box<dyn Error>>
{
    let mut suite = apache_queries()?;
    suite.cases.retain(|c| c.id == "inline-table.sql#11");
    assert_eq!(suite.cases.len(), 1);
    assert!(suite.cases[0].unordered);
    let check = |suite: &Suite<Outcome<QueryResult>>, profile, rows| -> Result<_, Box<dyn Error>> {
        let reply = serde_json::from_value(json!({
            "id":"inline-table.sql#11", "ansi":true,
            "result":{"schema":[{"name":"a","type":"string"},{"name":"b","type":"array<int>"}],
                      "rows":rows}
        }))?;
        Ok(suite
            .with_profile(profile)
            .check_batch(&[reply], UNIX_EPOCH, SystemTime::now())?
            .passed())
    };
    let reversed = json!([["two", "[2,3]"], ["one", "[0,1]"]]);
    for profile in [Profile::Full, Profile::Schema, Profile::Data] {
        assert_eq!(check(&suite, profile, reversed.clone())?, 1);
        for wrong in [
            json!([["two", "[2,3]"], ["one", "[1,0]"]]),
            json!([["one", "[0,1]"], ["one", "[0,1]"]]),
            json!([["one", "[0,1]"], ["two", "[2,3]"], ["two", "[2,3]"]]),
        ] {
            assert_eq!(check(&suite, profile, wrong)?, 0);
        }
    }
    suite.cases[0].unordered = false;
    assert_eq!(check(&suite, Profile::Full, reversed)?, 0);
    Ok(())
}

#[test]
fn data_ignores_only_output_names_even_when_another_difference_is_hidden()
-> Result<(), Box<dyn Error>> {
    let mut suite = registered_queries()?;
    suite.cases.retain(|q| q.id == "empty_rollup" && !q.ansi);
    let named = json!({
        "id":"empty_rollup", "ansi":false,
        "result":{"schema":[{"name":"count","type":"long"},{"name":"sum","type":"long"}],
                  "rows":[["0",null]]}
    });
    let check = |profile, value| -> Result<_, Box<dyn Error>> {
        let obs: Observation<QueryResult> = serde_json::from_value(value)?;
        let view = suite.with_profile(profile);
        let batch = view.check_batch(std::slice::from_ref(&obs), UNIX_EPOCH, SystemTime::now())?;
        let mut answer = Some(obs.outcome);
        let sync = view.run(|_| answer.take().ok_or("unexpected extra call"))?;
        assert_eq!(batch, sync);
        Ok(batch.failures().first().map(|f| f.kind))
    };
    assert_eq!(check(Profile::Data, named.clone())?, None);
    for profile in [Profile::Schema, Profile::Full] {
        assert_eq!(
            check(profile, named.clone())?,
            Some(FailureKind::TypeMismatch)
        );
    }
    for rows in [
        json!([]),
        json!([["0", "NULL"]]),
        json!([["0", null], ["0", null]]),
        json!([[null, "0"]]),
    ] {
        let mut changed = named.clone();
        changed["result"]["rows"] = rows;
        assert_eq!(
            check(Profile::Data, changed)?,
            Some(FailureKind::ValueMismatch)
        );
    }
    for schema in [
        json!([]),
        json!([{"name":"a","type":"long"},{"name":"b","type":"string"}]),
    ] {
        let mut changed = named.clone();
        changed["result"]["schema"] = schema;
        assert_eq!(
            check(Profile::Data, changed)?,
            Some(FailureKind::TypeMismatch)
        );
    }
    Ok(())
}

#[test]
fn documented_data_preserves_nested_types_and_errors() -> Result<(), Box<dyn Error>> {
    let suite: Suite<Outcome<TypedRows>> = serde_json::from_value(json!({
        "spark_version":"4.2.0","timezone":"UTC","tables":{},
        "cases":[{"id":"x","ansi":true,"sql":"SELECT 1","result":{
            "types":[{"type":"struct","fields":[{"name":"x","type":"integer","nullable":false}]}],
            "rows":[[[1]]]
        }}]
    }))?;
    let data = suite.with_profile(Profile::Data);
    let report=data.run(|_|Ok::<_,String>(Outcome::Success{result:TypedRows{
        types:vec![json!({"type":"struct","fields":[{"name":"y","type":"integer","nullable":false}]})],
        rows:vec![vec![json!([1])]]
    }}))?;
    assert_eq!(report.summary().type_mismatch, 1);
    let failed = data.run(|_| {
        Ok::<_, String>(Outcome::Failure {
            error: "ERROR".into(),
            types: vec![],
        })
    })?;
    assert_eq!(failed.summary().error_mismatch, 1);
    Ok(())
}
