#![cfg(feature = "arrow-variant")]

use std::error::Error;
use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, RecordBatch, StructArray};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use parquet_variant::VariantBuilder;
use parquet_variant_json::JsonToVariant;
use serde_json::json;
use spark_sql_conformance::{FromArrow, TypedRows};

fn decode(data: Option<&[u8]>, metadata: &[u8], marked: bool) -> Result<TypedRows, ArrowError> {
    let mut field = Field::new("metadata", DataType::Binary, false);
    if marked {
        field = field.with_metadata([("variant".into(), "true".into())].into());
    }
    let fields = vec![Field::new("value", DataType::Binary, true), field];
    let variant = StructArray::try_new(
        fields.into(),
        vec![
            Arc::new(BinaryArray::from(vec![data])),
            Arc::new(BinaryArray::from(vec![metadata])),
        ],
        None,
    )?;
    let batch = RecordBatch::try_from_iter([("v", Arc::new(variant) as ArrayRef)])?;
    TypedRows::from_arrow(&batch.schema(), &[batch])
}

#[test]
fn only_marked_buffers_decode_as_variant() -> Result<(), Box<dyn Error>> {
    let value = json!({"a": [1, null, true], "b": 0.8, "c": "hello"});
    let mut builder = VariantBuilder::new();
    builder.append_json(&value.to_string())?;
    let (metadata, bytes) = builder.finish();
    let variant = decode(Some(&bytes), &metadata, true)?;
    assert_eq!(variant.types, [json!("variant")]);
    assert_eq!(variant.rows[0][0], value);
    let normal = decode(Some(&bytes), &metadata, false)?;
    assert_eq!(normal.types[0]["type"], "struct");
    assert_eq!(normal.rows[0][0].as_array().map(Vec::len), Some(2));
    Ok(())
}

#[test]
fn reject_malformed_variant_layouts_and_buffers() {
    let fields = vec![
        Field::new("value", DataType::Utf8, true),
        Field::new("metadata", DataType::Binary, false)
            .with_metadata([("variant".into(), "true".into())].into()),
    ];
    let schema = Schema::new(vec![Field::new_struct("v", fields, true)]);
    assert!(matches!(
        TypedRows::from_arrow(&schema, &[]),
        Err(ArrowError::SchemaError(_))
    ));
    assert!(decode(None, &[1, 0, 0], true).is_err());
    assert!(decode(Some(&[]), &[1, 0, 0], true).is_err());
    assert!(decode(Some(&[0]), &[], true).is_err());
}

#[test]
fn json_null_is_distinct_from_sql_null_and_an_object_with_the_reserved_key() {
    // Spark parse_json('null') has a valid row and a one-byte null payload.
    let json_null = decode(Some(&[0]), &[1, 0, 0], true).unwrap();
    assert_eq!(json_null.rows[0][0], json!({"$variant": null}));
    let mut builder = VariantBuilder::new();
    builder.append_json(r#"{"$variant":null}"#).unwrap();
    let (metadata, bytes) = builder.finish();
    let object = decode(Some(&bytes), &metadata, true).unwrap();
    assert_eq!(object.rows[0][0], json!({"$variant": {"$variant": null}}));
}

#[test]
fn parquet_variant_decimal_keeps_every_digit() {
    // The Parquet Decimal8 payload contains a scale and a little-endian integer.
    let mut payload = vec![9 << 2, 17];
    payload.extend_from_slice(&612_000_000_000_000_001_i64.to_le_bytes());
    let result = decode(Some(&payload), &[1, 0, 0], true).unwrap();
    assert_eq!(result.rows[0][0], json!({"$variant":"6.12000000000000001"}));
}

#[test]
fn parquet_object_keys_never_become_numbers() {
    let mut builder = VariantBuilder::new();
    let mut object = builder.new_object();
    object.insert("$serde_json::private::Number", "6.12");
    object.finish();
    let (metadata, bytes) = builder.finish();
    let result = decode(Some(&bytes), &metadata, true).unwrap();
    let cell = &result.rows[0][0];
    assert_eq!(cell["$serde_json::private::Number"], "6.12");
    assert_eq!(
        cell.to_string(),
        r#"{"$serde_json::private::Number":"6.12"}"#
    );
}
