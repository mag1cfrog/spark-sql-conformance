//! Read Spark's two-buffer VARIANT representation with the Parquet decoder.

use arrow_array::{Array, StructArray, cast::AsArray};
use arrow_schema::{ArrowError, DataType, Fields};
use parquet_variant::Variant;
use parquet_variant_json::VariantToJson;
use serde_json::Value;

use crate::SqlResult;

pub(super) fn json_type(fields: &Fields) -> Result<Value, ArrowError> {
    let [value, metadata] = fields.as_ref() else {
        return Err(ArrowError::SchemaError(
            "expected two VARIANT fields".into(),
        ));
    };
    if value.name() != "value"
        || metadata.name() != "metadata"
        || value.data_type() != &DataType::Binary
        || metadata.data_type() != &DataType::Binary
        || metadata.is_nullable()
    {
        return Err(ArrowError::SchemaError(
            "VARIANT requires binary value and non-nullable binary metadata".into(),
        ));
    }
    Ok(Value::from("variant"))
}

pub(super) fn value(data: &StructArray, row: usize) -> Result<Value, ArrowError> {
    let value = data.column(0).as_binary::<i32>();
    let metadata = data.column(1).as_binary::<i32>();
    if value.is_null(row) || metadata.is_null(row) {
        return Err(ArrowError::CastError(
            "missing VARIANT buffer in a non-null row".into(),
        ));
    }
    let variant = Variant::try_new(metadata.value(row), value.value(row))?;
    SqlResult::variant_json(&variant.to_json_string()?)
        .map_err(|e| ArrowError::CastError(format!("invalid VARIANT: {e}")))
}
