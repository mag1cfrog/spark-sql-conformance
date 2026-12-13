#![cfg(feature = "arrow")]

use std::{collections::BTreeMap, io};

use arrow_ipc::reader::StreamReader;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use spark_sql_conformance::{
    ArrowResult, ExecutionError, InputMode, Profile, SparkSuite, SparkVersion, SqlResult,
    apache_queries, arrow_input, registered_queries, suite_sha256,
};

#[test]
fn rust_and_cli_receive_the_same_selected_streams_and_original_sql() -> io::Result<()> {
    for &version in SparkVersion::ALL {
        check_streams(version)?;
    }
    Ok(())
}

fn check_streams(version: SparkVersion) -> io::Result<()> {
    let batches = [
        InputMode::Arrow.request(&version.registered_queries()?, "registered")?,
        InputMode::Arrow.request(&version.documented_examples()?, "documented")?,
        InputMode::Arrow.request(&version.apache_queries()?, "apache")?,
        InputMode::Arrow.request(&version.regression_queries()?, "regressions")?,
    ];
    let mut groups = BTreeMap::new();
    let mut queries = Vec::new();
    for batch in &batches {
        assert_eq!(batch["spark_version"], version.as_str());
        assert_eq!(batch["input_mode"], "arrow");
        assert_eq!(batch["tables"], json!({}));
        for (id, tables) in batch["arrow_inputs"].as_object().unwrap() {
            groups.insert(id.as_str(), tables.as_array().unwrap());
        }
        queries.extend(batch["cases"].as_array().unwrap());
    }
    let mut stream_count = 0;
    let mut row_count = 0;
    let mut empty = 0;
    let mut explicit = vec![];
    let mut time_fields = 0;
    for table in groups.values().flat_map(|v| v.iter()) {
        assert_eq!(table.as_object().unwrap().len(), 2);
        let ipc = STANDARD
            .decode(table["ipc_base64"].as_str().unwrap())
            .unwrap();
        let reader = StreamReader::try_new(ipc.as_slice(), None).unwrap();
        assert!(!reader.schema().fields().is_empty());
        let schema = reader.schema();
        if let Some(raw) = schema.metadata().get("spark_schema") {
            let spark: serde_json::Value = serde_json::from_str(raw)?;
            let fields = spark["fields"].as_array().unwrap();
            assert_eq!(fields.len(), schema.fields().len());
            for (original, field) in fields.iter().zip(schema.fields()) {
                assert_eq!(original["name"], field.name().as_str());
                if matches!(field.data_type(), arrow_schema::DataType::Time64(_)) {
                    assert_eq!(original["type"], "time(6)");
                    time_fields += 1;
                }
                if field.data_type()
                    == &arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano)
                {
                    assert!(matches!(
                        original["type"].as_str(),
                        Some("interval year to month" | "interval month")
                    ));
                }
            }
            explicit.push(table["name"].as_str().unwrap());
        }
        let rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        stream_count += 1;
        row_count += rows;
        empty += usize::from(rows == 0);
    }
    let (inputs, total, using_tables) = match version {
        SparkVersion::V4_2 => ((70, 141, 584, 1), 9757, 4688),
        SparkVersion::V4_3 => ((76, 197, 700, 1), 9802, 4738),
        _ => panic!("review Arrow inputs for Spark {version}"),
    };
    assert_eq!((groups.len(), stream_count, row_count, empty), inputs);
    explicit.sort_unstable();
    assert_eq!(
        explicit,
        [
            "empty_table",
            "intervals",
            "t",
            "timediff_view",
            "trunc_time_view"
        ]
    );
    assert_eq!(time_fields, 3);

    let mut queries = queries.into_iter();
    let mut with_tables = 0;
    let mut last = None;
    let mut cleared = false;
    let report = SparkSuite::all()
        .with_spark_version(version)
        .with_arrow_inputs()
        .run::<SqlResult>(|case| {
            let query = queries.next().unwrap();
            let mut expected = json!({"id": case.id(), "ansi": case.ansi(), "sql": case.sql()});
            let id = query["input_id"].as_str();
            if let Some(key) = id {
                expected["input_id"] = json!(key);
                with_tables += 1;
                let tables = groups[key];
                assert_eq!(case.tables().len(), tables.len());
                for (table, encoded) in case.tables().iter().zip(tables) {
                    assert_eq!(encoded["name"], table.name);
                    assert_eq!(encoded["ipc_base64"], STANDARD.encode(table.ipc()));
                }
            } else {
                assert!(case.tables().is_empty());
            }
            assert_eq!(query, &expected);
            if last != Some((case.ansi(), id)) {
                assert!(case.reset_session());
                cleared |= matches!(last, Some((_, Some(_)))) && id.is_none();
            }
            last = Some((case.ansi(), id));
            Err(ExecutionError::unsupported("inspection only"))
        })?;
    assert_eq!(report.input_mode(), InputMode::Arrow);
    assert_eq!(report.summary().total, total);
    assert_eq!(with_tables, using_tables);
    assert!(queries.next().is_none() && cleared);
    Ok(())
}

#[test]
fn filtered_query_can_read_its_input_without_running_setup_sql() -> io::Result<()> {
    let report = SparkSuite::registered()
        .with_case("partition_input")
        .with_arrow_inputs()
        .with_ansi(false)
        .run(|case| {
            assert!(case.reset_session() && !case.ansi());
            assert_eq!(
                case.sql(),
                "SELECT id, customer_name, region FROM customers ORDER BY id"
            );
            let [active, customers] = case.tables() else {
                panic!("expected two tables")
            };
            assert_eq!(active.name, "active");
            assert_eq!(customers.name, "customers");
            let (schema, batches) = arrow_input!(arrow_ipc, active)?;
            assert_eq!(schema.fields().len(), 2);
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
            Ok(ArrowResult::from_ipc(customers.ipc())?)
        })?;
    assert!(report.is_success());
    assert_eq!(report.summary().total, 1);
    assert_eq!(serde_json::to_value(&report)?["input_mode"], "arrow");
    assert!(report.to_html().contains(r#""input_mode":"arrow""#));
    Ok(())
}

#[test]
fn selection_rejects_stale_inputs_and_separates_baselines_even_without_views() -> io::Result<()> {
    let mut suite = registered_queries()?;
    let sql = suite_sha256(&suite, Profile::Full)?;
    assert_eq!(
        sql,
        "901a85d597e7469f96160e2a94a724b30b8273f54593c006402e68590fde46fb"
    );
    assert_ne!(sql, InputMode::Arrow.suite_sha256(&suite, Profile::Full)?);
    suite.cases.truncate(1);
    let batch = InputMode::Arrow.request(&suite, "registered")?;
    assert_eq!(batch["arrow_inputs"].as_object().unwrap().len(), 1);
    suite.cases[0].expected.rows.clear();
    assert_eq!(batch, InputMode::Arrow.request(&suite, "registered")?);
    suite.tables.insert("active".into(), "select 0".into());
    assert!(InputMode::Arrow.request(&suite, "registered").is_err());
    assert!(
        InputMode::Arrow
            .suite_sha256(&suite, Profile::Full)
            .is_err()
    );
    let mut apache = apache_queries()?;
    apache.cases.retain(|c| c.id == "csv-functions.sql#16");
    let request = InputMode::Arrow.request(&apache, "apache")?;
    assert_eq!(request["arrow_inputs"], json!({}));
    assert!(request["cases"][0].get("input_id").is_none());
    assert_ne!(
        InputMode::Arrow.suite_sha256(&apache, Profile::Full)?,
        suite_sha256(&apache, Profile::Full)?
    );
    Ok(())
}

#[test]
fn reports_cannot_mix_input_modes() -> io::Result<()> {
    use spark_sql_conformance::{RunReport, SuiteReport};
    use std::time::SystemTime;

    let check = |name, mode| {
        let mut suite = registered_queries()?;
        suite.cases.truncate(1);
        let now = SystemTime::now();
        SuiteReport::check(name, suite, Profile::Full, mode, &[], now..=now)
    };
    let reports = vec![
        check("first", InputMode::Sql)?,
        check("second", InputMode::Arrow)?,
    ];
    let err = RunReport::from_suites(reports).err().unwrap();
    assert!(err.to_string().contains("same input mode"));
    Ok(())
}
