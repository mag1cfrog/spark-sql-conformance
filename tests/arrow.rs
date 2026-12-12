#![cfg(feature = "arrow")]

use std::error::Error;
use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray,
    Float32Array, Float64Array, Int8Array, Int32Array, Int64Array, NullArray, RecordBatch,
    StringArray, StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use serde_json::json;
use spark_sql_conformance::{
    FromArrow, Outcome, QueryResult, TypedRows, apache_queries, documented_examples,
    registered_queries,
};

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn runner_selects_the_suites_result_format() -> TestResult {
    let mut registered = registered_queries()?;
    registered.cases.retain(|q| q.id == "empty_rollup");
    let batch = RecordBatch::try_from_iter([
        ("n", Arc::new(Int64Array::from(vec![0])) as ArrayRef),
        ("total", Arc::new(Int64Array::from(vec![None]))),
    ])?;
    assert_eq!(registered.run(|_| Outcome::from_batch(&batch))?.passed(), 2);

    let mut apache = apache_queries()?;
    apache
        .cases
        .retain(|q| q.id == "ceil-floor-with-scale-param.sql#1");
    let decimal = Decimal128Array::from(vec![3]).with_precision_and_scale(2, 0)?;
    let batch = RecordBatch::try_from_iter([("ceil(2.5, 0)", Arc::new(decimal) as ArrayRef)])?;
    assert_eq!(apache.run(|_| Outcome::from_batch(&batch))?.passed(), 1);

    let mut documented = documented_examples()?;
    documented
        .cases
        .retain(|q| q.id == "aggregate.aggregate.avg/01");
    let batch =
        RecordBatch::try_from_iter([("avg", Arc::new(Float64Array::from(vec![2.0])) as ArrayRef)])?;
    assert_eq!(documented.run(|_| Outcome::from_batch(&batch))?.passed(), 2);
    Ok(())
}

#[test]
fn batches_keep_order_duplicates_dictionary_nulls_and_decimal_scale() -> TestResult {
    let names = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![Some(0), None, Some(1), Some(2)]),
        Arc::new(StringArray::from(vec![Some("NULL"), None, Some("")])),
    )?;
    let amounts = Decimal128Array::from(vec![12300, -1, 0, 100]).with_precision_and_scale(20, 2)?;
    let batch = RecordBatch::try_from_iter([
        ("name", Arc::new(names) as ArrayRef),
        ("amount", Arc::new(amounts)),
    ])?;
    let pieces = [batch.slice(1, 3), batch.slice(0, 1), batch.slice(0, 1)];
    let result = QueryResult::from_arrow(batch.schema_ref(), &pieces)?;
    assert_eq!(result.schema[0].data_type, "string");
    assert_eq!(result.schema[1].data_type, "decimal(20,2)");
    assert_eq!(
        json!(result.rows),
        json!([
            [null, "-0.01"],
            [null, "0.00"],
            ["", "1.00"],
            ["NULL", "123.00"],
            ["NULL", "123.00"]
        ])
    );
    Ok(())
}

#[test]
fn text_numbers_follow_the_pyspark_capture() -> TestResult {
    let decimals =
        Decimal128Array::from(vec![0, -1, 1230, 10000, 10]).with_precision_and_scale(10, 10)?;
    let batch = RecordBatch::try_from_iter([
        ("amount", Arc::new(decimals) as ArrayRef),
        (
            "value",
            Arc::new(Float64Array::from(vec![
                -1.2e-5,
                1e-6,
                1e16,
                1_000_000_000_000_000.0 + 0.25,
                -0.0,
            ])),
        ),
    ])?;
    let result = QueryResult::from_arrow(batch.schema_ref(), std::slice::from_ref(&batch))?;
    assert_eq!(
        json!(result.rows),
        json!([
            ["0E-10", "-1.2e-05"],
            ["-1E-10", "1e-06"],
            ["1.230E-7", "1e+16"],
            ["0.0000010000", "1000000000000000.2"],
            ["1.0E-9", "-0.0"]
        ])
    );
    // Arrow permits constructing out-of-range values. Formatting one can
    // silently drop digits, turning an incorrect answer into a match.
    let invalid = Decimal128Array::from(vec![123]).with_precision_and_scale(2, 0)?;
    let batch = RecordBatch::try_from_iter([("n", Arc::new(invalid) as ArrayRef)])?;
    assert!(TypedRows::from_arrow(&batch.schema(), &[batch]).is_err());
    Ok(())
}

#[test]
fn typed_cells_keep_exact_float_values_and_utc_microseconds() -> TestResult {
    let batch = RecordBatch::try_from_iter([
        (
            "f",
            Arc::new(Float32Array::from(vec![0.1, -0.0, f32::NAN])) as ArrayRef,
        ),
        (
            "d",
            Arc::new(Float64Array::from(vec![
                f64::from_bits(1),
                f64::INFINITY,
                -0.0,
            ])),
        ),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from(vec![-1, 0, 123000]).with_timezone("UTC")),
        ),
        (
            "local",
            Arc::new(TimestampMicrosecondArray::from(vec![0, 1, -1])),
        ),
    ])?;
    let result = TypedRows::from_arrow(batch.schema_ref(), std::slice::from_ref(&batch))?;
    assert_eq!(
        result.types,
        ["float", "double", "timestamp", "timestamp_ntz"]
    );
    assert_eq!(
        json!(result.rows),
        json!([
            [
                "0x1.99999a0000000p-4",
                "0x0.0000000000001p-1022",
                "1969-12-31T23:59:59.999999",
                "1970-01-01T00:00:00"
            ],
            [
                "-0x0.0p+0",
                "inf",
                "1970-01-01T00:00:00",
                "1970-01-01T00:00:00.000001"
            ],
            [
                "nan",
                "-0x0.0p+0",
                "1970-01-01T00:00:00.123000",
                "1969-12-31T23:59:59.999999"
            ]
        ])
    );
    Ok(())
}

#[test]
fn typed_results_keep_native_values_and_distinguish_binary_from_strings() -> TestResult {
    let batch = RecordBatch::try_from_iter([
        ("flag", Arc::new(BooleanArray::from(vec![true])) as ArrayRef),
        ("small", Arc::new(Int32Array::from(vec![42]))),
        ("large", Arc::new(Int64Array::from(vec![i64::MAX]))),
        ("s", Arc::new(StringViewArray::from(vec!["NULL"]))),
        ("b", Arc::new(BinaryArray::from(vec![b"ab".as_slice()]))),
        ("day", Arc::new(Date32Array::from(vec![0]))),
        ("n", Arc::new(NullArray::new(1))),
    ])?;
    let schema = batch.schema();
    let result = TypedRows::from_arrow(&schema, &[batch])?;
    assert_eq!(
        result.types,
        [
            "boolean", "integer", "long", "string", "binary", "date", "void"
        ]
    );
    assert_eq!(
        json!(result.rows),
        json!([[true, 42, i64::MAX, "NULL", "YWI=", "1970-01-01", null]])
    );
    Ok(())
}

#[test]
fn validate_types_even_without_rows_and_reject_schema_drift() -> TestResult {
    let schema = Schema::new(vec![Field::new("n", DataType::Int32, true)]);
    let empty = QueryResult::from_arrow(&schema, &[])?;
    assert!(empty.rows.is_empty());
    assert_eq!(empty.schema[0].data_type, "integer");
    let other = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
    let batches = [
        RecordBatch::new_empty(Arc::new(schema.clone())),
        RecordBatch::new_empty(Arc::new(other)),
    ];
    assert!(matches!(
        QueryResult::from_arrow(&schema, &batches),
        Err(ArrowError::SchemaError(_))
    ));
    let unsupported = Schema::new(vec![Field::new("n", DataType::UInt64, true)]);
    assert!(matches!(
        TypedRows::from_arrow(&unsupported, &[]),
        Err(ArrowError::NotYetImplemented(_))
    ));
    Ok(())
}
