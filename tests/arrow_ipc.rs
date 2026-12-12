#![cfg(feature = "arrow")]

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;
use spark_sql_conformance::{ArrowResult, Outcome, QueryResult, TypedRows, arrow_result};

fn batch() -> RecordBatch {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), None, Some(7)]));
    RecordBatch::try_from_iter([("n", values)]).unwrap()
}

#[test]
fn one_stream_supplies_both_suite_formats() {
    let batch = batch();
    let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
    writer.write(&batch.slice(0, 1)).unwrap();
    writer.write(&batch.slice(1, 2)).unwrap();
    let ipc = writer.into_inner().unwrap();
    let result = ArrowResult::from_ipc(ipc.as_slice())
        .unwrap()
        .into_outcome::<QueryResult>()
        .unwrap();
    assert_eq!(
        json!(result),
        json!({"result": {
            "schema":[{"name":"n","type":"integer"}], "rows":[["7"],[null],["7"]]
        }})
    );
    let typed = ArrowResult::from_ipc(ipc)
        .unwrap()
        .into_outcome::<TypedRows>()
        .unwrap();
    assert_eq!(
        json!(typed),
        json!({"result": {
            "types":["integer"], "rows":[[7],[null],[7]]
        }})
    );
}

#[test]
fn schema_without_batches_retains_the_type_and_name() {
    let schema = batch().schema();
    let batches = Vec::<RecordBatch>::new();
    let outcome: Outcome<QueryResult> = arrow_result!(arrow_ipc, schema, &batches)
        .unwrap()
        .into_outcome()
        .unwrap();
    assert_eq!(
        json!(outcome),
        json!({"result": {
            "schema":[{"name":"n","type":"integer"}], "rows":[]
        }})
    );
}

#[test]
fn accept_tighter_nullability_and_preserve_declared_schema() {
    let field = Field::new("n", DataType::Int32, true)
        .with_metadata([("owner".into(), "engine".into())].into());
    let schema = Schema::new(vec![field]);
    let nonnull =
        RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    assert!(!nonnull.schema_ref().field(0).is_nullable());
    let result = arrow_result!(arrow_ipc, schema, [nonnull, batch()])
        .unwrap()
        .into_outcome::<QueryResult>()
        .unwrap();
    assert_eq!(
        json!(result)["result"]["rows"],
        json!([["1"], ["7"], [null], ["7"]])
    );
}

#[test]
fn reject_mismatched_fields_before_writing() {
    for field in [
        Field::new("wrong", DataType::Int32, true),
        Field::new("n", DataType::Int64, true),
    ] {
        let schema = Schema::new(vec![field]);
        let error = arrow_result!(arrow_ipc, &schema, [batch()]).unwrap_err();
        assert!(error.to_string().contains("batch 0 column 0"));
    }
    let error = arrow_result!(arrow_ipc, Schema::empty(), [batch()]).unwrap_err();
    assert!(error.to_string().contains("1 fields, expected 0"));
}

#[test]
fn actual_nulls_survive_an_overly_strict_plan() {
    let schema = Schema::new(vec![Field::new("n", DataType::Int32, false)]);
    let result = arrow_result!(arrow_ipc, &schema, [batch()])
        .unwrap()
        .into_sql_result()
        .unwrap();
    assert_eq!(json!(result.rows), json!([[7], [null], [7]]));
}

#[test]
fn reject_missing_partial_or_multiple_streams() {
    let mut writer = StreamWriter::try_new(Vec::new(), batch().schema_ref()).unwrap();
    writer.write(&batch()).unwrap();
    let ipc = writer.into_inner().unwrap();
    assert!(ArrowResult::from_ipc([]).is_err());
    assert!(ArrowResult::from_ipc(&ipc[..ipc.len() - 1]).is_err());
    assert!(ArrowResult::from_ipc(&ipc[..ipc.len() / 2]).is_err());
    assert!(ArrowResult::from_ipc([ipc.as_slice(), ipc.as_slice()].concat()).is_err());
}

#[test]
fn unsigned_counts_keep_their_type_and_all_bits() -> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::UInt64Array;
    use spark_sql_conformance::{Profile, registered_queries};
    let counts = RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(UInt64Array::from(vec![0, u64::MAX])) as ArrayRef,
        ),
        (
            "total",
            Arc::new(arrow_array::Int64Array::from(vec![None, None])),
        ),
    ])?;
    let result = arrow_result!(arrow_ipc, counts.schema(), [&counts])?.into_sql_result()?;
    assert_eq!(result.types, ["uint64", "long"]);
    assert_eq!(json!(result.rows), json!([[0, null], [u64::MAX, null]]));
    let mut suite = registered_queries()?;
    suite.cases.retain(|c| c.id == "empty_rollup");
    let report = suite
        .with_profile(Profile::Data)
        .run(|_| arrow_result!(arrow_ipc, counts.schema(), [counts.slice(0, 1)])?.into_outcome())?;
    assert_eq!(report.summary().type_mismatch, 2);
    assert_eq!(report.summary().runner_error, 0);
    Ok(())
}

#[test]
fn timestamps_keep_negative_fractions_and_submicrosecond_values()
-> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::{
        Date32Array, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };
    let data = RecordBatch::try_from_iter([
        (
            "s",
            Arc::new(TimestampSecondArray::from(vec![-1]).with_timezone("UTC")) as ArrayRef,
        ),
        ("ms", Arc::new(TimestampMillisecondArray::from(vec![1]))),
        (
            "ns",
            Arc::new(TimestampNanosecondArray::from(vec![-1]).with_timezone("UTC")),
        ),
        ("d", Arc::new(Date32Array::from(vec![146097 * 1000]))),
    ])?;
    let result = arrow_result!(arrow_ipc, data.schema(), [&data])?.into_sql_result()?;
    assert_eq!(
        result.types,
        ["timestamp", "timestamp_ntz", "timestamp", "date"]
    );
    assert_eq!(
        json!(result.rows),
        json!([[
            "1969-12-31T23:59:59",
            "1970-01-01T00:00:00.001000",
            "1969-12-31T23:59:59.999999999",
            "+401970-01-01"
        ]])
    );
    let query = QueryResult::try_from(result)?;
    assert_eq!(
        query.rows[0][2].as_deref(),
        Some("1969-12-31 23:59:59.999999999")
    );
    Ok(())
}

#[test]
fn engine_hints_disambiguate_time_and_interval_without_rounding()
-> Result<(), Box<dyn std::error::Error>> {
    use arrow_array::{DurationMicrosecondArray, IntervalYearMonthArray, Time64NanosecondArray};
    let data = RecordBatch::try_from_iter([
        (
            "t",
            Arc::new(Time64NanosecondArray::from(vec![1_120_000_000])) as ArrayRef,
        ),
        ("d", Arc::new(DurationMicrosecondArray::from(vec![-1]))),
        ("y", Arc::new(IntervalYearMonthArray::from(vec![13]))),
    ])?;
    let run = || arrow_result!(arrow_ipc, data.schema(), [&data]);
    let inferred = run()?.into_sql_result()?;
    let partial = run()?
        .with_types([json!("time(2)"), json!(null), json!(null)])
        .into_sql_result()?;
    assert_eq!(
        partial.types,
        ["time(2)", "duration(us)", "interval_year_month"]
    );
    assert_eq!(
        inferred.types,
        ["time(9)", "duration(us)", "interval_year_month"]
    );
    let declared = [
        json!("time(2)"),
        json!("interval second"),
        json!("interval month"),
    ];
    let exact = run()?.with_types(declared.clone()).into_sql_result()?;
    assert_eq!(exact.types, declared);
    assert_eq!(
        json!(QueryResult::try_from(exact)?.rows),
        json!([["00:00:01.12", "-0 00:00:00.000001000", "1-1"]])
    );
    for (i, ty) in [
        (0, "time(1)"),
        (1, "interval minute"),
        (2, "interval year"),
        (0, "integer"),
    ] {
        let mut bad = declared.clone();
        bad[i] = json!(ty);
        assert!(run()?.with_types(bad).into_sql_result().is_err());
    }
    Ok(())
}

#[test]
fn eof_can_end_a_schema_or_a_batch_without_body_bytes() {
    let empty =
        RecordBatch::try_from_iter([("n", Arc::new(arrow_array::NullArray::new(4)) as ArrayRef)])
            .unwrap();
    for b in [empty, batch().slice(0, 0), batch()] {
        for include in [false, true] {
            let mut writer = StreamWriter::try_new(Vec::new(), b.schema_ref()).unwrap();
            if include {
                writer.write(&b).unwrap();
            }
            let bytes = writer.into_inner().unwrap();
            let eof = bytes.len() - 8;
            let result = ArrowResult::from_ipc(&bytes[..eof])
                .unwrap()
                .into_sql_result()
                .unwrap();
            assert_eq!(result.names, ["n"]);
            assert_eq!(result.rows.len(), if include { b.num_rows() } else { 0 });
            for len in eof + 1..bytes.len() {
                assert!(ArrowResult::from_ipc(&bytes[..len]).is_err());
            }
            assert!(ArrowResult::from_ipc(&bytes[..eof - 1]).is_err());
        }
    }
}

#[test]
fn hints_cannot_widen_time32_precision_on_an_empty_result() {
    for unit in [
        arrow_schema::TimeUnit::Second,
        arrow_schema::TimeUnit::Millisecond,
    ] {
        let schema = Schema::new(vec![Field::new("t", DataType::Time32(unit), true)]);
        let ipc = arrow_result!(arrow_ipc, schema, Vec::<RecordBatch>::new()).unwrap();
        assert!(
            ipc.with_types([json!("time(6)")])
                .into_sql_result()
                .is_err()
        );
    }
}
