use std::{io, time::SystemTime};

use spark_sql_conformance::{
    ExecutionError, InputMode, Profile, RunReport, SparkSuite, SparkVersion, SqlResult, SuiteReport,
};

#[test]
fn only_exact_bundled_releases_can_be_selected() {
    assert_eq!(SparkVersion::default(), SparkVersion::V4_2);
    for &version in SparkVersion::ALL {
        assert_eq!(
            version.to_string().parse::<SparkVersion>().unwrap(),
            version
        );
    }
    for unsupported in ["", "4.3", "latest", "4.3.1", " 4.3.0"] {
        assert!(unsupported.parse::<SparkVersion>().is_err());
    }
}

#[test]
fn version_selects_real_answers_for_the_same_sql() -> io::Result<()> {
    let id = "scalar.vector.vector_cosine_similarity/01";
    // The same SQL differs by one float32 step between these two releases.
    let mut sql = None;
    for version in [SparkVersion::V4_2, SparkVersion::V4_3] {
        let run = SparkSuite::documented()
            .with_case(id)
            .with_ansi(true)
            .with_spark_version(version)
            .run(|case| {
                assert_eq!(case.spark_version(), version);
                let query = case.sql();
                assert_eq!(query, sql.get_or_insert_with(|| query.to_owned()));
                Ok(SqlResult {
                    names: vec!["cosine".into()],
                    types: vec![serde_json::json!("float")],
                    rows: vec![vec![serde_json::json!(0.9746318459510803)]],
                })
            })?;
        assert_eq!(run.spark_version(), version.as_str());
        assert_eq!(run.summary().total, 1);
        assert_eq!(
            run.summary().value_mismatch,
            usize::from(version == SparkVersion::V4_2)
        );
        assert_eq!(run.is_success(), version == SparkVersion::V4_3);
    }
    Ok(())
}

#[test]
fn all_collections_share_one_release() -> io::Result<()> {
    for (version, total) in [(SparkVersion::V4_2, 9757), (SparkVersion::V4_3, 9802)] {
        let run = SparkSuite::all()
            .with_spark_version(version)
            .run::<SqlResult>(|case| {
                assert_eq!(case.spark_version(), version);
                Err(ExecutionError::unsupported("inspect version"))
            })?;
        assert_eq!(run.summary().total, total);
        assert_eq!(run.suites().len(), 4);
        assert!(
            run.suites()
                .iter()
                .all(|s| s.spark_version == version.as_str())
        );
    }
    Ok(())
}

#[test]
fn reports_cannot_mix_reference_releases() -> io::Result<()> {
    let check = |version: SparkVersion, name| {
        let mut suite = version.registered_queries()?;
        suite.cases.truncate(1);
        let now = SystemTime::now();
        SuiteReport::check(name, suite, Profile::Full, InputMode::Sql, &[], now..=now)
    };
    let reports = vec![
        check(SparkVersion::V4_2, "one")?,
        check(SparkVersion::V4_3, "two")?,
    ];
    let err = RunReport::from_suites(reports).err().unwrap();
    assert!(err.to_string().contains("same Spark version"));
    Ok(())
}

#[cfg(feature = "arrow")]
#[test]
fn arrow_selection_and_release_selection_commute() -> io::Result<()> {
    let version = SparkVersion::V4_3;
    let id = "group-analytics.sql#105";
    let mut suite = version.apache_queries()?;
    let request = InputMode::Arrow.request(&suite, "apache")?;
    assert_eq!(request["spark_version"], "4.3.0");
    suite.cases.retain(|q| q.id == id);
    let expected = InputMode::Arrow.suite_sha256(&suite, Profile::Full)?;
    for selection in [
        SparkSuite::apache()
            .with_spark_version(version)
            .with_arrow_inputs(),
        SparkSuite::apache()
            .with_arrow_inputs()
            .with_spark_version(version),
    ] {
        let report = selection.with_case(id).run::<SqlResult>(|case| {
            assert_eq!(case.spark_version(), version);
            assert!(!case.tables().is_empty());
            for table in case.tables() {
                let _ = spark_sql_conformance::arrow_input!(arrow_ipc, table)?;
            }
            Err(ExecutionError::sql("PLAN_VALIDATION_FAILED_RULE_IN_BATCH"))
        })?;
        assert!(report.is_success());
        assert_eq!(report.suites()[0].suite_sha256, expected);
    }
    Ok(())
}
