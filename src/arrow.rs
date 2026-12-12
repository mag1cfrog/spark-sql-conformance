//! Convert small, collected Arrow query results using the suite's result format.

use arrow_array::cast::AsArray;
use arrow_array::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};
use arrow_array::types::{
    Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType,
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, RecordBatch, downcast_dictionary_array};
use arrow_schema::{ArrowError, DataType, Schema, TimeUnit};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;

use crate::{Column, Outcome, QueryResult, TypedRows};

/// Build a reference-compatible result from a physical schema and ordered batches.
/// Supplying the schema preserves the columns even if the engine emits no batches.
///
/// Both formats accept nulls, booleans, signed integers, floats, UTF-8 strings,
/// Spark decimals with nonnegative scale, dates and microsecond timestamps.
/// Dictionary columns use the value type. [TypedRows] also accepts binary data.
/// Timestamps with a time zone represent UTC instants. Use a UTC session.
/// Unsupported types return an error even for an empty result.
pub trait FromArrow: Sized {
    fn from_arrow(schema: &Schema, batches: &[RecordBatch]) -> Result<Self, ArrowError>;
}

impl<T: FromArrow> Outcome<T> {
    /// The suite selects the result format. Report SQL errors separately
    /// through [Outcome::Failure]. Conversion errors stop the run.
    ///
    /// ```
    /// use arrow_array::RecordBatch;
    /// use arrow_schema::{ArrowError, SchemaRef};
    /// use spark_sql_conformance::{Outcome, Query, Report, Suite};
    ///
    /// fn check(
    ///     suite: &Suite,
    ///     mut execute: impl FnMut(Query<'_>) -> Result<(SchemaRef, Vec<RecordBatch>), ArrowError>,
    /// ) -> Result<Report, ArrowError> {
    ///     suite.run(|query| {
    ///         let (schema, batches) = execute(query)?;
    ///         Outcome::from_arrow(&schema, &batches)
    ///     })
    /// }
    /// ```
    pub fn from_arrow(schema: &Schema, batches: &[RecordBatch]) -> Result<Self, ArrowError> {
        T::from_arrow(schema, batches).map(|result| Self::Success { result })
    }

    /// Convert a single batch with its own schema.
    pub fn from_batch(batch: &RecordBatch) -> Result<Self, ArrowError> {
        Self::from_arrow(batch.schema_ref(), std::slice::from_ref(batch))
    }
}

impl FromArrow for QueryResult {
    fn from_arrow(schema: &Schema, batches: &[RecordBatch]) -> Result<Self, ArrowError> {
        let columns = schema
            .fields()
            .iter()
            .map(|field| {
                Ok(Column {
                    name: field.name().clone(),
                    data_type: spark_type(field.data_type(), Format::Text)?,
                })
            })
            .collect::<Result<_, ArrowError>>()?;
        let rows = rows(schema, batches, Format::Text, |value| match value {
            Value::Null => None,
            Value::String(text) => Some(text),
            other => Some(other.to_string()),
        })?;
        Ok(Self {
            schema: columns,
            rows,
        })
    }
}

impl FromArrow for TypedRows {
    fn from_arrow(schema: &Schema, batches: &[RecordBatch]) -> Result<Self, ArrowError> {
        let types = schema
            .fields()
            .iter()
            .map(|field| spark_type(field.data_type(), Format::Typed).map(Value::String))
            .collect::<Result<_, _>>()?;
        let rows = rows(schema, batches, Format::Typed, std::convert::identity)?;
        Ok(Self { types, rows })
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Format {
    Text,
    Typed,
}

fn spark_type(ty: &DataType, format: Format) -> Result<String, ArrowError> {
    use DataType::*;
    Ok(match ty {
        Null => "void",
        Boolean => "boolean",
        Int8 => "byte",
        Int16 => "short",
        Int32 => "integer",
        Int64 => "long",
        Float32 => "float",
        Float64 => "double",
        Utf8 | LargeUtf8 | Utf8View => "string",
        Dictionary(_, value) => return spark_type(value, format),
        Decimal32(p, s) | Decimal64(p, s) | Decimal128(p, s) | Decimal256(p, s)
            if (1..=38).contains(p) && (0..=(*p as i8)).contains(s) =>
        {
            return Ok(format!("decimal({p},{s})"));
        }
        Date32 => "date",
        Timestamp(TimeUnit::Microsecond, None) => "timestamp_ntz",
        Timestamp(TimeUnit::Microsecond, Some(_)) => "timestamp",
        Binary | LargeBinary | BinaryView if format == Format::Typed => "binary",
        _ => return Err(unsupported(ty)),
    }
    .into())
}

fn unsupported(ty: &DataType) -> ArrowError {
    ArrowError::NotYetImplemented(format!("no Spark reference encoding for {ty}"))
}

fn rows<T>(
    schema: &Schema,
    batches: &[RecordBatch],
    format: Format,
    convert: impl Fn(Value) -> T,
) -> Result<Vec<Vec<T>>, ArrowError> {
    let mut rows = Vec::new();
    for (index, batch) in batches.iter().enumerate() {
        if batch.schema_ref().fields() != schema.fields() {
            return Err(ArrowError::SchemaError(format!(
                "batch {index} fields differ from the executed schema"
            )));
        }
        for row in 0..batch.num_rows() {
            let cells = batch
                .columns()
                .iter()
                .map(|column| cell(column.as_ref(), row, format).map(&convert));
            rows.push(cells.collect::<Result<_, _>>()?);
        }
    }
    Ok(rows)
}

fn decimal<D: DecimalType>(array: &dyn Array, row: usize) -> Result<Value, ArrowError> {
    let values = array.as_primitive::<D>();
    D::validate_decimal_precision(values.value(row), values.precision(), values.scale())?;
    // Python Decimal uses scientific notation below 1e-6, retaining the scale.
    let text = values.value_as_string(row);
    if values.scale() > 6 && text.trim_start_matches('-').starts_with("0.000000") {
        return Ok(scientific(&text, true).into());
    }
    Ok(text.into())
}

fn cell(array: &dyn Array, row: usize, format: Format) -> Result<Value, ArrowError> {
    use DataType::*;
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    Ok(match array.data_type() {
        Null => Value::Null,
        Boolean => array.as_boolean().value(row).into(),
        Int8 => array.as_primitive::<Int8Type>().value(row).into(),
        Int16 => array.as_primitive::<Int16Type>().value(row).into(),
        Int32 => array.as_primitive::<Int32Type>().value(row).into(),
        Int64 => array.as_primitive::<Int64Type>().value(row).into(),
        Float32 => float(
            f64::from(array.as_primitive::<Float32Type>().value(row)),
            format,
        )
        .into(),
        Float64 => float(array.as_primitive::<Float64Type>().value(row), format).into(),
        Utf8 => array.as_string::<i32>().value(row).into(),
        LargeUtf8 => array.as_string::<i64>().value(row).into(),
        Utf8View => array.as_string_view().value(row).into(),
        Dictionary(_, _) => {
            downcast_dictionary_array!(
                array => {
                    return match array.key(row) {
                        Some(key) => cell(array.values().as_ref(), key, format),
                        None => Ok(Value::Null),
                    };
                }
                ty => return Err(unsupported(ty)),
            )
        }
        Decimal32(_, _) => return decimal::<Decimal32Type>(array, row),
        Decimal64(_, _) => return decimal::<Decimal64Type>(array, row),
        Decimal128(_, _) => return decimal::<Decimal128Type>(array, row),
        Decimal256(_, _) => return decimal::<Decimal256Type>(array, row),
        Binary => STANDARD.encode(array.as_binary::<i32>().value(row)).into(),
        LargeBinary => STANDARD.encode(array.as_binary::<i64>().value(row)).into(),
        BinaryView => STANDARD.encode(array.as_binary_view().value(row)).into(),
        Date32 => date32_to_datetime(array.as_primitive::<Date32Type>().value(row))
            .ok_or_else(|| ArrowError::CastError("date outside supported range".into()))?
            .date()
            .to_string()
            .into(),
        Timestamp(TimeUnit::Microsecond, _) => {
            let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
            let time = timestamp_us_to_datetime(micros)
                .ok_or_else(|| ArrowError::CastError("timestamp outside supported range".into()))?;
            let pattern = match (format, micros % 1_000_000) {
                (Format::Typed, 0) => "%Y-%m-%dT%H:%M:%S",
                (Format::Typed, _) => "%Y-%m-%dT%H:%M:%S%.6f",
                (Format::Text, 0) => "%Y-%m-%d %H:%M:%S",
                (Format::Text, _) => "%Y-%m-%d %H:%M:%S%.6f",
            };
            time.format(pattern).to_string().into()
        }
        ty => return Err(unsupported(ty)),
    })
}

// Convert a small fixed-point fraction to Python's decimal or float notation.
fn scientific(text: &str, decimal: bool) -> String {
    let sign = if text.starts_with('-') { "-" } else { "" };
    let fraction = &text[sign.len() + 2..];
    let digits = fraction.trim_start_matches('0');
    if digits.is_empty() {
        return format!("0E-{}", fraction.len());
    }
    let power = fraction.len() - digits.len() + 1;
    let (leading, rest) = digits.split_at(1);
    let point = if rest.is_empty() { "" } else { "." };
    let exponent = if decimal {
        format!("E-{power}")
    } else {
        format!("e-{power:02}")
    };
    format!("{sign}{leading}{point}{rest}{exponent}")
}

fn float(value: f64, format: Format) -> String {
    if !value.is_finite() {
        return value.to_string().to_ascii_lowercase();
    }
    if format == Format::Text {
        // The JSON formatter rounds shortest decimal ties to even like Python.
        let text = Value::from(value).to_string();
        if text.trim_start_matches('-').starts_with("0.0000") {
            return scientific(&text, false);
        }
        if let Some((mantissa, exponent)) = text.split_once('e')
            && let Ok(power) = exponent.parse::<i32>()
        {
            return format!("{mantissa}e{power:+03}");
        }
        return text;
    }
    // The typed capture uses Python float.hex(), including signed zero and subnormals.
    let sign = if value.is_sign_negative() { "-" } else { "" };
    if value == 0.0 {
        return format!("{sign}0x0.0p+0");
    }
    let bits = value.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as i32;
    let leading = u8::from(exponent != 0);
    let fraction = bits & ((1 << 52) - 1);
    let power = exponent.max(1) - 1023;
    format!("{sign}0x{leading}.{fraction:013x}p{power:+}")
}
