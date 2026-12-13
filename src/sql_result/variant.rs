//! Preserve the distinction between an absent SQL cell and a JSON value.

use super::{SqlResult, invalid};
use crate::json_slices;
use serde_json::{Value, json};
use std::io;

// Tag only at the cell boundary. A JSON null inside an object or array
// is already unambiguous. Escape a literal object with the same shape.
fn variant_tag(value: &Value) -> Option<&Value> {
    let object = value.as_object()?;
    if object.len() == 1 {
        object.get("$variant")
    } else {
        None
    }
}

impl SqlResult {
    /// Encode one non-null Spark VARIANT from its decoded JSON value.
    /// Pass SQL NULL directly as `Value::Null`. This helper distinguishes
    /// JSON null from SQL NULL and escapes objects with just a `$variant` key.
    pub fn variant_cell(value: Value) -> Value {
        // Direct TypedRows callbacks bypass SqlResult::encode_rows.
        Self::variant_json(&value.to_string()).unwrap_or_else(|_| tagged(value))
    }

    /// Encode a non-null VARIANT from JSON text without rounding its numbers.
    /// Use this instead of parsing into a [Value] first for exact decimals.
    pub fn variant_json(text: &str) -> io::Result<Value> {
        let canonical = canonical(text)?;
        Ok(cell(&canonical))
    }
}

fn tagged(value: Value) -> Value {
    if value.is_null() || variant_tag(&value).is_some() {
        Value::Object([("$variant".into(), value)].into_iter().collect())
    } else {
        value
    }
}

// Decode validated canonical JSON with the same numeric limits in every
// build. Construct objects directly so no key is a private serde_json tag.
fn plain_value(text: &str) -> Option<Value> {
    match text.as_bytes()[0] {
        b'{' => json_slices::object(text)
            .ok()?
            .into_iter()
            .map(|(key, value)| Some((key, plain_value(value)?)))
            .collect::<Option<_>>()
            .map(Value::Object),
        b'[' => json_slices::array(text)
            .ok()?
            .into_iter()
            .map(plain_value)
            .collect::<Option<_>>()
            .map(Value::Array),
        b'0'..=b'9' | b'-' => text
            .parse::<i64>()
            .map(Value::from)
            .or_else(|_| text.parse::<u64>().map(Value::from))
            .or_else(|_| text.parse::<f64>().map(Value::from))
            .ok(),
        _ => serde_json::from_str(text).ok(),
    }
}

// Use a text envelope if ordinary JSON would lose digits.
fn cell(canonical: &str) -> Value {
    if let Some(decoded) = plain_value(canonical)
        && serde_json::to_string(&decoded).is_ok_and(|s| s == canonical)
    {
        return tagged(decoded);
    }
    json!({"$variant":canonical})
}

pub(super) fn encode(value: &mut Value, typed: bool) -> io::Result<()> {
    let raw = match variant_tag(value) {
        Some(Value::String(text)) => text.clone(),
        Some(inner) if inner.is_null() || variant_tag(inner).is_some() => inner.to_string(),
        Some(_) => return Err(invalid("invalid $variant envelope")),
        None => value.to_string(),
    };
    let text = canonical(&raw)?;
    *value = if typed { cell(&text) } else { text.into() };
    Ok(())
}

fn canonical(text: &str) -> io::Result<String> {
    serde_json::from_str::<serde::de::IgnoredAny>(text)?;
    canonical_value(text.trim(), 0)
}

// Sorting independently of serde_json's map order gives the same text
// with preserve_order enabled.
fn canonical_value(text: &str, depth: usize) -> io::Result<String> {
    if depth >= 128 {
        return Err(invalid("VARIANT exceeds JSON nesting limit"));
    }
    match text.as_bytes()[0] {
        b'{' => {
            let fields = json_slices::object(text)?;
            let mut parts = Vec::with_capacity(fields.len());
            for (key, value) in fields {
                parts.push(format!(
                    "{}:{}",
                    serde_json::to_string(&key)?,
                    canonical_value(value, depth + 1)?
                ));
            }
            Ok(format!("{{{}}}", parts.join(",")))
        }
        b'[' => {
            let parts = json_slices::array(text)?
                .into_iter()
                .map(|item| canonical_value(item, depth + 1))
                .collect::<io::Result<Vec<_>>>()?;
            Ok(format!("[{}]", parts.join(",")))
        }
        b'"' => Ok(serde_json::to_string(&serde_json::from_str::<String>(
            text,
        )?)?),
        b'0'..=b'9' | b'-' => Ok(canonical_decimal(text).unwrap_or_else(|| text.to_owned())),
        _ => Ok(text.to_owned()),
    }
}

// Spark renders VARIANT decimals without insignificant trailing zeros.
// Move the point using the original digits. Never round through f64 or
// expand a large exponent beyond Spark's fixed-point range.
fn canonical_decimal(raw: &str) -> Option<String> {
    if !raw.contains(['.', 'e', 'E']) {
        return None;
    }
    let magnitude = raw.trim_start_matches('-');
    let (mantissa, exponent) = magnitude.split_once(['e', 'E']).unwrap_or((magnitude, "0"));
    let exponent = exponent.parse::<i32>().ok()?;
    if !(-38..=38).contains(&exponent) {
        return None;
    }
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let mut digits = format!("{whole}{fraction}");
    let point = whole.len() as i64 + i64::from(exponent);
    if point <= 0 {
        digits = format!("0.{}{digits}", "0".repeat((-point) as usize));
    } else if point as usize >= digits.len() {
        digits.push_str(&"0".repeat(point as usize - digits.len()));
    } else {
        digits.insert(point as usize, '.');
    }
    let digits = digits.trim_start_matches('0');
    let digits = if digits.contains('.') {
        digits.trim_end_matches('0').trim_end_matches('.')
    } else {
        digits
    };
    if digits.is_empty() {
        return Some("0".into());
    }
    let sign = if raw.starts_with('-') { "-" } else { "" };
    let zero = if digits.starts_with('.') { "0" } else { "" };
    Some(format!("{sign}{zero}{digits}"))
}
