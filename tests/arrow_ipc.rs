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
        Field::new("n", DataType::Int32, false),
    ] {
        let schema = Schema::new(vec![field]);
        let error = arrow_result!(arrow_ipc, &schema, [batch()]).unwrap_err();
        assert!(error.to_string().contains("batch 0 column 0"));
    }
    let error = arrow_result!(arrow_ipc, Schema::empty(), [batch()]).unwrap_err();
    assert!(error.to_string().contains("1 fields, expected 0"));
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
