//! One engine response for all reference collections.

mod variant;

use std::io;

use chrono::Timelike;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Column, Outcome, QueryResult, TypedRows};

/// A named, typed result in column order. All suites accept this shape.
/// Use Spark JSON types. Cells follow [TypedRows] except that finite floats
/// are JSON numbers. Use "nan", "inf" and "-inf" for non-finite floats.
/// Names and types are required even when the query returned zero rows.
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SqlResult {
    pub names: Vec<String>,
    pub types: Vec<Value>,
    pub rows: Vec<Vec<Value>>,
}

impl SqlResult {
    /// Let the receiving suite select its reference representation.
    pub fn into_outcome<T: TryFrom<Self, Error = io::Error>>(self) -> io::Result<Outcome<T>> {
        T::try_from(self).map(|result| Outcome::Success { result })
    }

    fn encode_rows(&mut self, format: Format) -> io::Result<()> {
        if self.names.len() != self.types.len() {
            return Err(invalid(format!(
                "got {} names for {} types",
                self.names.len(),
                self.types.len()
            )));
        }
        for (i, row) in self.rows.iter_mut().enumerate() {
            if row.len() != self.types.len() {
                return Err(invalid(format!(
                    "row {} has {} cells for {} types",
                    i + 1,
                    row.len(),
                    self.types.len()
                )));
            }
            for (j, (value, ty)) in row.iter_mut().zip(&self.types).enumerate() {
                encode(value, ty, format).map_err(|e| {
                    invalid(format!(
                        "row {}, column {} ({}): {e}",
                        i + 1,
                        j + 1,
                        self.names[j]
                    ))
                })?;
            }
        }
        Ok(())
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

impl TryFrom<SqlResult> for TypedRows {
    type Error = io::Error;

    fn try_from(mut result: SqlResult) -> io::Result<Self> {
        for ty in &result.types {
            simple_name(ty)?;
        }
        result.encode_rows(Format::Typed)?;
        Ok(Self {
            types: result.types,
            rows: result.rows,
        })
    }
}

impl TryFrom<SqlResult> for QueryResult {
    type Error = io::Error;

    fn try_from(mut result: SqlResult) -> io::Result<Self> {
        result.encode_rows(Format::Text)?;
        let schema = result
            .names
            .into_iter()
            .zip(&result.types)
            .map(|(name, ty)| {
                Ok(Column {
                    name,
                    data_type: simple_name(ty)?,
                })
            })
            .collect::<io::Result<_>>()?;
        let rows = result
            .rows
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|value| (!value.is_null()).then(|| text(value)))
                    .collect()
            })
            .collect();
        Ok(Self { schema, rows })
    }
}

fn child_name(ty: &Value) -> io::Result<String> {
    Ok(match ty.as_str() {
        Some("integer") => "int".into(),
        Some("long") => "bigint".into(),
        Some("short") => "smallint".into(),
        Some("byte") => "tinyint".into(),
        _ => simple_name(ty)?,
    })
}

fn fields(ty: &Value) -> io::Result<&[Value]> {
    ty["fields"]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| invalid("missing struct fields"))
}

fn simple_name(ty: &Value) -> io::Result<String> {
    match ty["type"].as_str() {
        Some("array") => Ok(format!("array<{}>", child_name(&ty["elementType"])?)),
        Some("map") => Ok(format!(
            "map<{},{}>",
            child_name(&ty["keyType"])?,
            child_name(&ty["valueType"])?
        )),
        Some("union") => {
            let fields = fields(ty)?
                .iter()
                .map(|f| {
                    let id = f["id"]
                        .as_i64()
                        .ok_or_else(|| invalid("missing union field ID"))?;
                    let name = f["name"]
                        .as_str()
                        .ok_or_else(|| invalid("missing union field name"))?;
                    Ok(format!("{id}:{name}:{}", child_name(&f["type"])?))
                })
                .collect::<io::Result<Vec<_>>>()?;
            Ok(format!("union<{}>", fields.join(",")))
        }
        Some("struct") => {
            let fields = fields(ty)?
                .iter()
                .map(|f| {
                    let name = f["name"]
                        .as_str()
                        .ok_or_else(|| invalid("missing struct field name"))?;
                    Ok(format!("{name}:{}", child_name(&f["type"])?))
                })
                .collect::<io::Result<Vec<_>>>()?;
            Ok(format!("struct<{}>", fields.join(",")))
        }
        _ => ty
            .as_str()
            .filter(|s| valid_scalar_name(s))
            .map(str::to_owned)
            .ok_or_else(|| invalid(format!("invalid SQL type {ty}"))),
    }
}

// A scalar must not introduce fields when rendered inside a Spark type.
// The comma in decimal(precision,scale) belongs to the scalar itself.
fn valid_scalar_name(name: &str) -> bool {
    if name.starts_with("decimal(") {
        return decimal_params(name).is_some();
    }
    !name.is_empty() && !name.contains(['<', '>', ',', ':'])
}

#[derive(Clone, Copy, PartialEq)]
enum Format {
    Typed,
    Text,
    Nested,
}

fn text(value: Value) -> String {
    match value {
        Value::String(s) => s,
        _ => value.to_string(),
    }
}

fn encode(v: &mut Value, ty: &Value, format: Format) -> io::Result<()> {
    if v.is_null() {
        return Ok(());
    }
    let typed = format == Format::Typed;
    let child = if typed { Format::Typed } else { Format::Nested };
    let bad = || invalid(format!("invalid cell for {ty}"));
    match ty["type"].as_str() {
        Some("union") => {
            let [tag, value] = v.as_array_mut().ok_or_else(bad)?.as_mut_slice() else {
                return Err(bad());
            };
            let field = fields(ty)?
                .iter()
                .find(|f| f["id"] == *tag)
                .ok_or_else(bad)?;
            encode(value, &field["type"], child)?;
            if !typed {
                *v = format!("[{tag},{}]", text(value.take())).into();
            }
        }
        Some("array") => {
            let values = v.as_array_mut().ok_or_else(bad)?;
            for item in values.iter_mut() {
                // The Apache importer captures top-level timestamp arrays as JSON.
                let style = if format == Format::Text && ty["elementType"] == "timestamp" {
                    Format::Text
                } else {
                    child
                };
                encode(item, &ty["elementType"], style)?;
                if style == Format::Text && !item.is_null() {
                    *item = item.to_string().into();
                }
            }
            if !typed {
                let parts: Vec<_> = values.drain(..).map(text).collect();
                *v = format!("[{}]", parts.join(",")).into();
            }
        }
        Some("struct") => {
            let values = v.as_array_mut().ok_or_else(bad)?;
            let fields = fields(ty)?;
            if values.len() != fields.len() {
                return Err(bad());
            }
            let mut parts = Vec::new();
            for (item, field) in values.iter_mut().zip(fields) {
                encode(item, &field["type"], child)?;
                if !typed {
                    parts.push(format!("{}:{}", field["name"], text(item.take())));
                }
            }
            if !typed {
                *v = format!("{{{}}}", parts.join(",")).into();
            }
        }
        Some("map") => {
            let mut parts = Vec::new();
            for pair in v.as_array_mut().ok_or_else(bad)? {
                let [key, value] = pair.as_array_mut().ok_or_else(bad)?.as_mut_slice() else {
                    return Err(bad());
                };
                if key.is_null() {
                    return Err(bad());
                }
                encode(key, &ty["keyType"], child)?;
                encode(value, &ty["valueType"], child)?;
                if !typed {
                    parts.push(format!("{}:{}", text(key.take()), text(value.take())));
                }
            }
            if !typed {
                parts.sort();
                *v = format!("{{{}}}", parts.join(",")).into();
            }
        }
        _ => return scalar(v, ty.as_str().ok_or_else(bad)?, format),
    }
    Ok(())
}

// The engine supplies the collation name. Preserve it exactly for type
// comparison, and never interpret SQL fragments as part of the type.
pub(crate) fn collated_string(name: &str) -> bool {
    name.strip_prefix("string collate ").is_some_and(|id| {
        id.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            && id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
    })
}

fn scalar(v: &mut Value, name: &str, format: Format) -> io::Result<()> {
    let typed = format == Format::Typed;
    let bad = || invalid(format!("invalid cell for {name}"));
    // Spark simpleString uses these aliases inside arrays, maps and structs.
    // Validate their cells just as strictly as the Spark JSON names.
    let name = match name {
        "tinyint" => "byte",
        "smallint" => "short",
        "int" => "integer",
        "bigint" => "long",
        _ => name,
    };
    match name {
        "float" | "double" => {
            let n = match v.as_str() {
                Some("nan") => f64::NAN,
                Some("inf") => f64::INFINITY,
                Some("-inf") => f64::NEG_INFINITY,
                _ => v.as_f64().ok_or_else(bad)?,
            };
            let single = name == "float";
            if single && n.is_finite() && !(n as f32).is_finite() {
                return Err(bad());
            }
            let n = if single { f64::from(n as f32) } else { n };
            *v = if typed {
                float_hex(n)
            } else {
                float_text(n, single)
            }
            .into();
        }
        "variant" => variant::encode(v, typed)?,
        "boolean" if v.is_boolean() => {}
        "byte" if v.as_i64().is_some_and(|x| i8::try_from(x).is_ok()) => {}
        "short" if v.as_i64().is_some_and(|x| i16::try_from(x).is_ok()) => {}
        "integer" if v.as_i64().is_some_and(|x| i32::try_from(x).is_ok()) => {}
        "long" if v.is_i64() => {}
        "uint8" if v.as_u64().is_some_and(|x| u8::try_from(x).is_ok()) => {}
        "uint16" if v.as_u64().is_some_and(|x| u16::try_from(x).is_ok()) => {}
        "uint32" if v.as_u64().is_some_and(|x| u32::try_from(x).is_ok()) => {}
        "uint64" if v.is_u64() => {}
        "void" | "boolean" | "byte" | "short" | "integer" | "long" | "uint8" | "uint16"
        | "uint32" | "uint64" => return Err(bad()),
        "interval year" | "interval month" | "interval year to month" => {
            let months = v
                .as_str()
                .and_then(|s| s.strip_prefix("INTERVAL '"))
                .and_then(|s| s.strip_suffix("' YEAR TO MONTH"))
                .filter(|s| valid_year_month(s, name))
                .ok_or_else(bad)?;
            if !typed {
                *v = months.into();
            }
        }
        name if name.starts_with("interval ") => {
            let us = v.as_i64().ok_or_else(bad)?;
            let tick = interval_tick(name).ok_or_else(bad)?;
            if us % tick != 0 {
                return Err(bad());
            }
            if !typed {
                *v = duration(us).into();
            }
        }
        "duration(s)" | "duration(ms)" | "duration(us)" | "duration(ns)" => {
            if !v.is_i64() {
                return Err(bad());
            }
        }
        _ if !v.is_string() => return Err(bad()),
        ty if format == Format::Nested && (ty == "string" || collated_string(ty)) => {
            // Hive leaves quotes in strings like XML text intact. Escape
            // delimiters next to quotes so one value cannot become two.
            let s = v.as_str().ok_or_else(bad)?;
            *v = if s.contains('"') && s.contains([',', ':', ']', '}']) {
                v.to_string()
            } else {
                format!("\"{s}\"")
            }
            .into();
        }
        ty if ty.starts_with("decimal(") => {
            if !valid_decimal(v.as_str().ok_or_else(bad)?, ty) {
                return Err(bad());
            }
        }
        "date" => validate_date(v.as_str().ok_or_else(bad)?)?,
        name if name.starts_with("time(") || matches!(name, "timestamp" | "timestamp_ntz") => {
            *v = temporal_text(v.as_str().ok_or_else(bad)?, name, format)?.into();
        }
        _ => {}
    }
    Ok(())
}

fn valid_year_month(raw: &str, ty: &str) -> bool {
    let magnitude = raw.strip_prefix('-').unwrap_or(raw);
    let Some((years, months)) = magnitude.split_once('-') else {
        return false;
    };
    let (Ok(years), Ok(months)) = (years.parse::<u32>(), months.parse::<u32>()) else {
        return false;
    };
    let limit = if raw.starts_with('-') {
        i32::MIN.unsigned_abs()
    } else {
        i32::MAX as u32
    };
    !raw.contains('+')
        && months < 12
        && (ty != "interval year" || months == 0)
        && u64::from(years) * 12 + u64::from(months) <= u64::from(limit)
}

fn decimal_params(ty: &str) -> Option<(usize, usize)> {
    let (precision, scale) = ty
        .strip_prefix("decimal(")?
        .strip_suffix(')')?
        .split_once(',')?;
    let precision = precision.parse().ok()?;
    let scale = scale.parse().ok()?;
    ((1..=38).contains(&precision) && scale <= precision).then_some((precision, scale))
}

// Decimal strings preserve the declared scale, including Spark's scientific
// notation for very small values. Never concatenate unchecked cell text.
fn valid_decimal(raw: &str, ty: &str) -> bool {
    let Some((precision, scale)) = decimal_params(ty) else {
        return false;
    };
    let value = raw.strip_prefix('-').unwrap_or(raw);
    let (mantissa, exponent) = value.split_once(['e', 'E']).unwrap_or((value, "0"));
    let Ok(exponent) = exponent.parse::<i64>() else {
        return false;
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    !whole.is_empty()
        && !mantissa.ends_with('.')
        && whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
        && exponent == fraction.len() as i64 - scale as i64
        && mantissa
            .bytes()
            .filter(|b| *b != b'.')
            .skip_while(|b| *b == b'0')
            .count()
            <= precision
}

// Hive prints fixed-point values, while Arrow and Python may use an
// exponent. Validation guarantees the unscaled digits have exactly the
// declared scale. Never round through a float or allocate by the exponent.
pub(crate) fn canonical_decimal(text: &mut String, ty: &str) {
    if !ty.starts_with("decimal(") || !valid_decimal(text, ty) {
        return;
    }
    let (_, scale) = decimal_params(ty).unwrap();
    let mantissa = text.split(['E', 'e']).next().unwrap();
    let digits = mantissa.trim_start_matches('-').replace('.', "");
    let digits = digits.trim_start_matches('0');
    let mut fixed = format!("{digits:0>width$}", width = scale + 1);
    if scale > 0 {
        fixed.insert(fixed.len() - scale, '.');
    }
    if text.starts_with('-') && !digits.is_empty() {
        fixed.insert(0, '-');
    }
    *text = fixed;
}

// The last interval field determines the smallest representable step in microseconds.
pub(crate) fn interval_tick(ty: &str) -> Option<i64> {
    const MINUTE: i64 = 60_000_000;
    match ty {
        "interval day" => Some(24 * 60 * MINUTE),
        "interval hour" | "interval day to hour" => Some(60 * MINUTE),
        "interval minute" | "interval hour to minute" | "interval day to minute" => Some(MINUTE),
        "interval second"
        | "interval minute to second"
        | "interval hour to second"
        | "interval day to second" => Some(1),
        _ => None,
    }
}

fn validate_date(date: &str) -> io::Result<()> {
    let bad = || invalid(format!("invalid date {date}"));
    let mut parts = date.rsplitn(3, '-');
    let day = parts.next().and_then(|s| s.parse().ok()).ok_or_else(bad)?;
    let month = parts.next().and_then(|s| s.parse().ok()).ok_or_else(bad)?;
    let year: i64 = parts.next().and_then(|s| s.parse().ok()).ok_or_else(bad)?;
    // Arrow's supported year range exceeds chrono's. Leap years repeat.
    chrono::NaiveDate::from_ymd_opt(year.rem_euclid(400) as i32, month, day).ok_or_else(bad)?;
    Ok(())
}

fn temporal_text(input: &str, name: &str, format: Format) -> io::Result<String> {
    let bad = || invalid(format!("invalid {name} value {input}"));
    let mut output = String::new();
    let (clock, precision) = if name.starts_with("time(") {
        let precision = if name == "time(9)" {
            9
        } else {
            crate::documented::time_precision(&Value::from(name)).ok_or_else(bad)?
        };
        if input == "24:00:00" {
            return Ok(input.into());
        }
        (input, precision)
    } else {
        let (date, time) = input.split_once(['T', ' ']).ok_or_else(bad)?;
        validate_date(date)?;
        // The suite runs in UTC. Strip only a zero offset from TIMESTAMP.
        // TIMESTAMP_NTZ must stay zone-free.
        let time = if name == "timestamp" {
            time.strip_suffix('Z')
                .or_else(|| time.strip_suffix("+00:00"))
                .unwrap_or(time)
        } else {
            time
        };
        output.push_str(date);
        output.push(if format == Format::Typed { 'T' } else { ' ' });
        (time, 9)
    };
    if clock
        .split_once('.')
        .is_some_and(|(_, f)| f.is_empty() || f.len() > 9)
    {
        return Err(bad());
    }
    let time = clock.parse::<chrono::NaiveTime>().map_err(|_| bad())?;
    let ns = time.nanosecond();
    if ns >= 1_000_000_000 || !ns.is_multiple_of(10_u32.pow(9 - precision)) {
        return Err(bad());
    }
    output.push_str(&format!(
        "{:02}:{:02}:{:02}",
        time.hour(),
        time.minute(),
        time.second()
    ));
    if ns != 0 {
        let fraction = format!(".{ns:09}");
        if format == Format::Typed || (name == "timestamp" && format == Format::Text) {
            output.push_str(if ns.is_multiple_of(1000) {
                &fraction[..7]
            } else {
                &fraction
            });
        } else {
            output.push_str(fraction.trim_end_matches('0'));
        }
    }
    Ok(output)
}

fn duration(us: i64) -> String {
    let n = us.unsigned_abs();
    let s = n / 1_000_000;
    let sign = if us < 0 { "-" } else { "" };
    format!(
        "{sign}{} {:02}:{:02}:{:02}.{:06}000",
        s / 86400,
        s / 3600 % 24,
        s / 60 % 60,
        s % 60,
        n % 1_000_000
    )
}

pub(crate) fn nonfinite_float_text(n: f64) -> Option<&'static str> {
    match n {
        f64::INFINITY => Some("Infinity"),
        f64::NEG_INFINITY => Some("-Infinity"),
        _ if n.is_nan() => Some("NaN"),
        _ => None,
    }
}

fn float_text(n: f64, single: bool) -> String {
    if let Some(text) = nonfinite_float_text(n) {
        return text.into();
    }
    if n != 0.0 && !(0.001..1e7).contains(&n.abs()) {
        let s = if single {
            format!("{:E}", n as f32)
        } else {
            format!("{n:E}")
        };
        if !s.contains('.') {
            return s.replace('E', ".0E");
        }
        s
    } else if single {
        format!("{:?}", n as f32)
    } else {
        format!("{n:?}")
    }
}

pub(crate) fn float_hex(value: f64) -> String {
    if !value.is_finite() {
        return value.to_string().to_ascii_lowercase();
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
