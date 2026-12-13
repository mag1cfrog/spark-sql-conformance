#![cfg(feature = "arrow")]

use std::error::Error;
use std::sync::Arc;

use arrow_array::builder::{
    DurationMicrosecondBuilder, Int32Builder, ListBuilder, MapBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::types::{Int8Type, Int32Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, DictionaryArray,
    FixedSizeListArray, Float32Array, Float64Array, Int8Array, Int32Array, Int64Array,
    LargeListArray, LargeListViewArray, ListArray, ListViewArray, NullArray, RecordBatch,
    StringArray, StringViewArray, StructArray, Time64NanosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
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
fn text_cells_keep_binary_bytes_and_the_first_utc_year() -> TestResult {
    let binary = BinaryArray::from(vec![Some(b"1".as_slice()), Some(&[0, 255]), None]);
    let times =
        TimestampMicrosecondArray::from(vec![Some(-62_135_596_800_000_000), Some(-1), None])
            .with_timezone("UTC");
    let batch =
        RecordBatch::try_from_iter([("b", Arc::new(binary) as ArrayRef), ("ts", Arc::new(times))])?;
    let result = QueryResult::from_arrow(&batch.schema(), &[batch])?;
    assert_eq!(result.schema[0].data_type, "binary");
    assert_eq!(result.schema[1].data_type, "timestamp");
    assert_eq!(
        json!(result.rows),
        json!([
            ["MQ==", "0001-01-01 00:00:00"],
            ["AP8=", "1969-12-31 23:59:59.999999"],
            [null, null]
        ])
    );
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

#[test]
fn nested_structs_distinguish_null_parents_null_elements_and_empty_lists() -> TestResult {
    let lists = LargeListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(99)]),
        None,
        Some(vec![]),
        Some(vec![Some(3), None, Some(3)]),
    ]);
    let id = Field::new("id", DataType::Int32, false)
        .with_metadata([("SPARK::metadata::json".into(), r#"{"tag":7}"#.into())].into());
    let items = Field::new("items", lists.data_type().clone(), true);
    let records = StructArray::try_new(
        vec![id, items].into(),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(lists),
        ],
        Some(vec![false, true, true, true].into()),
    )?;
    let batch = RecordBatch::try_from_iter([("record", Arc::new(records) as ArrayRef)])?;
    let schema = batch.schema();
    let result = TypedRows::from_arrow(&schema, &[batch.slice(0, 2), batch.slice(2, 2)])?;
    assert_eq!(
        result.types,
        [json!({"type":"struct","fields":[
            {"name":"id","type":"integer","nullable":false,"metadata":{"tag":7}},
            {"name":"items","type":{"type":"array","elementType":"integer","containsNull":true},
             "nullable":true,"metadata":{}}
        ]})]
    );
    assert_eq!(
        json!(result.rows),
        json!([[null], [[2, null]], [[3, []]], [[4, [3, null, 3]]]])
    );
    assert_eq!(TypedRows::from_arrow(&schema, &[])?.types, result.types);
    assert!(QueryResult::from_arrow(&schema, &[]).is_err());
    Ok(())
}

#[test]
fn list_encodings_keep_element_order_and_nulls() -> TestResult {
    let values = [Some([Some(2), None, Some(1)])];
    let arrays: [ArrayRef; 4] = [
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(values)),
        Arc::new(ListViewArray::from_iter_primitive::<Int32Type, _, _>(
            values,
        )),
        Arc::new(LargeListViewArray::from_iter_primitive::<Int32Type, _, _>(
            values,
        )),
        Arc::new(FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            values, 3,
        )),
    ];
    for array in arrays {
        let batch = RecordBatch::try_from_iter([("items", array)])?;
        let text = QueryResult::from_arrow(&batch.schema(), std::slice::from_ref(&batch))?;
        assert_eq!(text.schema[0].data_type, "array<int>");
        assert_eq!(text.rows[0][0].as_deref(), Some("[2,null,1]"));
        let result = TypedRows::from_arrow(&batch.schema(), &[batch])?;
        assert_eq!(
            result.types,
            [json!({"type":"array","elementType":"integer","containsNull":true})]
        );
        assert_eq!(json!(result.rows), json!([[[2, null, 1]]]));
    }
    Ok(())
}

#[test]
fn apache_timestamp_arrays_use_utc_text_and_preserve_nulls() -> TestResult {
    let mut list = ListBuilder::new(TimestampMicrosecondBuilder::new().with_timezone("UTC"));
    list.values().append_value(0);
    list.values().append_null();
    list.values().append_value(12);
    list.append(true);
    list.append_null();
    list.append(true);
    let batch = RecordBatch::try_from_iter([("items", Arc::new(list.finish()) as ArrayRef)])?;
    let result = QueryResult::from_arrow(&batch.schema(), &[batch])?;
    assert_eq!(result.schema[0].data_type, "array<timestamp>");
    assert_eq!(
        result.rows[0][0].as_deref(),
        Some(r#"["1970-01-01 00:00:00",null,"1970-01-01 00:00:00.000012"]"#)
    );
    assert_eq!(result.rows[1][0], None);
    assert_eq!(result.rows[2][0].as_deref(), Some("[]"));
    Ok(())
}

#[test]
fn map_keys_keep_their_type_and_entry_order_does_not_affect_comparison() -> TestResult {
    let mut suite = documented_examples()?;
    suite
        .cases
        .retain(|q| q.id == "scalar.lambda.map_filter/01");
    let mut map = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new())
        .with_values_field(Field::new("value", DataType::Int32, false));
    map.keys().append_slice(&[3, 1]);
    map.values().append_slice(&[-1, 0]);
    map.append(true)?;
    let batch = RecordBatch::try_from_iter([("m", Arc::new(map.finish()) as ArrayRef)])?;
    assert_eq!(suite.run(|_| Outcome::from_batch(&batch))?.passed(), 2);
    Ok(())
}

#[test]
fn invalid_map_keys_and_ambiguous_intervals_fail_even_without_rows() {
    let schema = Schema::new(vec![Field::new_map(
        "m",
        "entries",
        Field::new("key", DataType::Int32, true),
        Field::new("value", DataType::Utf8, true),
        false,
        true,
    )]);
    assert!(matches!(
        TypedRows::from_arrow(&schema, &[]),
        Err(ArrowError::SchemaError(_))
    ));
    let intervals = DataType::new_list(DataType::Duration(TimeUnit::Microsecond), false);
    let schema = Schema::new(vec![Field::new("a", intervals, true)]);
    assert!(matches!(
        TypedRows::from_arrow(&schema, &[]),
        Err(ArrowError::NotYetImplemented(_))
    ));
}

#[cfg(not(feature = "arrow-variant"))]
#[test]
fn spark_variant_buffers_are_not_ordinary_structs() {
    let metadata = Field::new("metadata", DataType::Binary, false)
        .with_metadata([("variant".into(), "true".into())].into());
    let fields = vec![Field::new("value", DataType::Binary, false), metadata];
    let schema = Schema::new(vec![Field::new_struct("v", fields, true)]);
    assert!(matches!(
        TypedRows::from_arrow(&schema, &[]),
        Err(ArrowError::NotYetImplemented(_))
    ));
}

#[test]
fn same_arrow_data_can_have_different_spark_interval_types() -> TestResult {
    let mut suite = documented_examples()?;
    suite
        .cases
        .retain(|q| q.id == "aggregate.aggregate.approx_percentile/04");
    let element = Field::new("element", DataType::Duration(TimeUnit::Microsecond), false);
    let mut list = ListBuilder::new(DurationMicrosecondBuilder::new()).with_field(element);
    list.values().append_slice(&[1_000_000, 2_000_000]);
    list.append(true);
    let batch = RecordBatch::try_from_iter([("a", Arc::new(list.finish()) as ArrayRef)])?;
    let schema = batch.schema();
    let batches = [batch];
    let run = |element_type: &str| {
        let types = [json!({"type":"array","elementType":element_type,"containsNull":false})];
        suite.run(|_| Outcome::from_arrow_with_types(&schema, &batches, &types))
    };
    assert_eq!(run("interval second")?.passed(), 2);
    // The same physical values with a different valid qualifier must fail comparison.
    assert_eq!(run("interval day to second")?.failures().len(), 2);
    assert!(matches!(
        run("interval month"),
        Err(ArrowError::SchemaError(_))
    ));
    assert!(matches!(run("long"), Err(ArrowError::SchemaError(_))));
    Ok(())
}

#[test]
fn declared_types_cannot_override_arrow_even_on_empty_results() -> TestResult {
    let schema = Schema::new(vec![Field::new_struct(
        "s",
        vec![Field::new_list(
            "a",
            Field::new("element", DataType::Int32, true),
            false,
        )],
        true,
    )]);
    let inferred = TypedRows::from_arrow(&schema, &[])?;
    let convert =
        |types: &[serde_json::Value]| TypedRows::from_arrow_with_types(&schema, &[], types);
    assert_eq!(convert(&inferred.types)?, inferred);
    assert!(matches!(convert(&[]), Err(ArrowError::SchemaError(_))));
    for (path, value) in [
        ("/fields/0/name", json!("other")),
        ("/fields/0/nullable", json!(true)),
        ("/fields/0/type/elementType", json!("long")),
        ("/fields/0/type/containsNull", json!(false)),
    ] {
        let mut wrong = inferred.types.clone();
        *wrong[0].pointer_mut(path).ok_or("missing field")? = value;
        assert!(
            matches!(convert(&wrong), Err(ArrowError::SchemaError(_))),
            "{path}"
        );
    }
    Ok(())
}

#[test]
fn nested_durations_preserve_signed_microseconds_and_nulls() -> TestResult {
    let mut map = MapBuilder::new(None, Int32Builder::new(), DurationMicrosecondBuilder::new());
    map.keys().append_slice(&[1, 2]);
    map.values().append_value(-1);
    map.values().append_null();
    map.append(true)?;
    let batch = RecordBatch::try_from_iter([("m", Arc::new(map.finish()) as ArrayRef)])?;
    let schema = batch.schema();
    let batches = [batch];
    let convert = |value: &str| {
        let types =
            [json!({"type":"map","keyType":"integer","valueType":value,"valueContainsNull":true})];
        TypedRows::from_arrow_with_types(&schema, &batches, &types)
    };
    assert_eq!(
        json!(convert("interval hour to second")?.rows),
        json!([[[[1, -1], [2, null]]]])
    );
    assert!(matches!(
        convert("interval minute"),
        Err(ArrowError::CastError(_))
    ));
    Ok(())
}

#[test]
fn time_precision_is_checked_without_truncating_data() -> TestResult {
    let convert = |ns: i64, ty: &str| {
        let time = Time64NanosecondArray::from(vec![ns]);
        let batch = RecordBatch::try_from_iter([("t", Arc::new(time) as ArrayRef)])?;
        TypedRows::from_arrow_with_types(&batch.schema(), &[batch], &[json!(ty)])
    };
    assert_eq!(convert(0, "time(0)")?.rows[0][0], "00:00:00");
    assert_eq!(
        convert(1_120_000_000, "time(2)")?.rows[0][0],
        "00:00:01.120000"
    );
    assert_eq!(
        convert(86_399_999_999_000, "time(6)")?.rows[0][0],
        "23:59:59.999999"
    );
    assert_eq!(convert(1, "time(9)")?.rows[0][0], "00:00:00.000000001");
    for (ns, ty) in [
        (1, "time(6)"),
        (1_000_000, "time(2)"),
        (-1_000, "time(6)"),
        (86_400_000_000_000, "time(0)"),
    ] {
        assert!(matches!(convert(ns, ty), Err(ArrowError::CastError(_))));
    }
    for ty in ["time(7)", "time(8)"] {
        assert!(matches!(convert(0, ty), Err(ArrowError::SchemaError(_))));
    }
    Ok(())
}

#[test]
fn calendar_intervals_keep_separate_signs_and_elapsed_hours() -> TestResult {
    use arrow_array::{IntervalMonthDayNanoArray, types::IntervalMonthDayNano as Interval};
    let convert = |items: Vec<Option<Interval>>| {
        let a = Arc::new(IntervalMonthDayNanoArray::from(items)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("i", a)])?;
        TypedRows::from_arrow(&batch.schema(), &[batch])
    };
    let actual = convert(vec![
        None,
        Some(Interval::new(0, 0, 0)),
        Some(Interval::new(-13, 1, -1000)),
        Some(Interval::new(1, -2, 259_200_100_100_000)),
        Some(Interval::new(0, 0, -3_660_250_000_000)),
    ])?;
    assert_eq!(actual.types, [json!("interval")]);
    assert_eq!(
        json!(actual.rows),
        json!([
            [null],
            ["0 seconds"],
            ["-1 years -1 months 1 days -0.000001 seconds"],
            ["1 months -2 days 72 hours 0.1001 seconds"],
            ["-1 hours -1 minutes -0.25 seconds"]
        ])
    );
    assert!(matches!(
        convert(vec![Some(Interval::new(0, 0, 1))]),
        Err(ArrowError::CastError(_))
    ));
    Ok(())
}

#[test]
fn year_month_intervals_preserve_qualifiers_and_reject_fractional_years() -> TestResult {
    use arrow_array::IntervalYearMonthArray;
    let convert = |months: i32, ty: &str| {
        let a = Arc::new(IntervalYearMonthArray::from(vec![months])) as ArrayRef;
        let b = RecordBatch::try_from_iter([("i", a)])?;
        assert!(TypedRows::from_arrow(&b.schema(), &[]).is_err());
        TypedRows::from_arrow_with_types(&b.schema(), &[b], &[json!(ty)])
    };
    assert_eq!(
        convert(-11, "interval month")?.rows[0][0],
        "INTERVAL '-0-11' YEAR TO MONTH"
    );
    assert_eq!(
        convert(i32::MIN, "interval year to month")?.rows[0][0],
        "INTERVAL '-178956970-8' YEAR TO MONTH"
    );
    let year = convert(12, "interval year")?;
    let month = convert(12, "interval month")?;
    assert_eq!(year.rows, month.rows);
    assert_ne!(year.types, month.types);
    assert!(matches!(
        convert(13, "interval year"),
        Err(ArrowError::CastError(_))
    ));
    assert!(matches!(
        convert(0, "interval day"),
        Err(ArrowError::SchemaError(_))
    ));
    Ok(())
}

#[test]
fn time64_microseconds_check_precision_and_range_before_conversion() -> TestResult {
    use arrow_array::Time64MicrosecondArray;
    let convert = |us, ty: &str| {
        let a = Arc::new(Time64MicrosecondArray::from(vec![us])) as ArrayRef;
        let b = RecordBatch::try_from_iter([("t", a)])?;
        TypedRows::from_arrow_with_types(&b.schema(), &[b], &[json!(ty)])
    };
    assert_eq!(convert(1, "time(6)")?.rows[0][0], "00:00:00.000001");
    assert_eq!(
        convert(61_100_000, "time(1)")?.rows[0][0],
        "00:01:01.100000"
    );
    for invalid in [-1, 1, 86_400_000_000, i64::MAX, i64::MIN] {
        assert!(matches!(
            convert(invalid, "time(3)"),
            Err(ArrowError::CastError(_))
        ));
    }
    Ok(())
}
