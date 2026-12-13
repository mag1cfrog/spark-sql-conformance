//! Keep original VARIANT number tokens in batch and JSON Lines replies.

use crate::json_slices::{array, object};
use serde::{Deserialize, Deserializer, de::DeserializeOwned};
use serde_json::Value;
use spark_sql_conformance::{Outcome, SqlResult};
use std::io;

// The wire format can carry both the original engine message and a
// structured condition. Only the normalized error goes into Observation.
#[derive(Deserialize)]
pub(super) struct Response<T> {
    pub id: String,
    pub ansi: bool,
    pub window_us: Option<[u64; 2]>,
    #[serde(default, deserialize_with = "condition")]
    pub condition: Option<String>,
    #[serde(flatten)]
    pub outcome: Outcome<T>,
}

fn condition<'de, D: Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    // Reject explicit null while allowing an absent field.
    String::deserialize(de).map(Some)
}

pub(super) fn batch<T: DeserializeOwned>(output: &[u8]) -> io::Result<Vec<Response<T>>> {
    let text =
        std::str::from_utf8(output).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    array(text)?.into_iter().map(observation).collect()
}

pub(super) fn observation<T: DeserializeOwned>(text: &str) -> io::Result<Response<T>> {
    // Most replies have no VARIANT cells. Account for escaped type names.
    if (text.contains("\"variant\"") || text.contains(r"\u"))
        && let Some(exact) = with_variants(text)?
    {
        return Ok(serde_json::from_str(&exact)?);
    }
    Ok(serde_json::from_str(text)?)
}

// Observation uses flatten and untagged enums. Both buffer numbers before
// dispatching to SqlResult, so protect exact cells before that step.
fn with_variants(text: &str) -> io::Result<Option<String>> {
    let reply = object(text)?;
    let Some(result) = reply.get("result") else {
        return Ok(None);
    };
    let fields = object(result)?;
    let (Some(types), Some(rows)) = (fields.get("types"), fields.get("rows")) else {
        return Ok(None);
    };
    let types: Vec<Value> = serde_json::from_str(types)?;
    if !types.iter().any(has_variant) {
        return Ok(None);
    }
    // Copy everything outside VARIANT cells verbatim so the normal
    // deserializer still validates the original reply and all field names.
    let mut exact = String::with_capacity(text.len());
    let mut copied = 0;
    for row in array(rows)? {
        for (raw, ty) in array(row)?.into_iter().zip(&types) {
            if has_variant(ty) {
                // Each borrowed cell is a subslice of the original line.
                let start = raw.as_ptr() as usize - text.as_ptr() as usize;
                exact.push_str(&text[copied..start]);
                exact.push_str(&serde_json::to_string(&read_cell(raw, ty)?)?);
                copied = start + raw.len();
            }
        }
    }
    exact.push_str(&text[copied..]);
    Ok(Some(exact))
}

fn has_variant(ty: &Value) -> bool {
    match ty {
        Value::Array(elements) => elements.iter().any(has_variant),
        Value::Object(fields) => fields.values().any(has_variant),
        _ => ty == "variant",
    }
}

fn wire_variant(text: &str) -> io::Result<Value> {
    let value = SqlResult::variant_json(text)?;
    // The next deserialize would interpret these object keys as serde_json
    // markers. Protect the whole cell, including any escaped or nested keys.
    if text.contains("$serde_json::private::") || text.contains(r"\u") {
        let encoded = value.to_string();
        if encoded.contains(r#""$serde_json::private::Number":"#)
            || encoded.contains(r#""$serde_json::private::RawValue":"#)
        {
            return Ok(serde_json::json!({"$variant": text}));
        }
    }
    Ok(value)
}

fn read_cell(text: &str, ty: &Value) -> io::Result<Value> {
    if text == "null" {
        return Ok(Value::Null);
    }
    if ty == "variant" {
        if text.starts_with('{') {
            let fields = object(text)?;
            if fields.len() == 1
                && let Some(inner) = fields.get("$variant")
            {
                // Invalid envelopes stay intact for row-level validation.
                if inner.starts_with('"') {
                    let raw = serde_json::from_str::<String>(inner)?;
                    if let Ok(value) = wire_variant(&raw) {
                        return Ok(value);
                    }
                } else if inner.starts_with('{') {
                    let object = object(inner)?;
                    if object.len() == 1 && object.contains_key("$variant") {
                        return wire_variant(inner);
                    }
                }
                return Ok(serde_json::from_str(text)?);
            }
        }
        return wire_variant(text);
    }
    if !text.starts_with('[') {
        return Ok(serde_json::from_str(text)?);
    }
    let cells = array(text)?;
    let mut items = Vec::with_capacity(cells.len());
    for (i, cell) in cells.into_iter().enumerate() {
        items.push(match ty["type"].as_str() {
            Some("array") => read_cell(cell, &ty["elementType"])?,
            Some("struct") => read_cell(cell, &ty["fields"][i]["type"])?,
            Some("map") if cell.starts_with('[') => {
                let pair = array(cell)?;
                if let [k, v] = pair.as_slice() {
                    Value::Array(vec![
                        read_cell(k, &ty["keyType"])?,
                        read_cell(v, &ty["valueType"])?,
                    ])
                } else {
                    serde_json::from_str(cell)?
                }
            }
            Some("union") if i == 1 => {
                let field = ty["fields"]
                    .as_array()
                    .and_then(|fields| fields.iter().find(|f| items.first() == f.get("id")));
                if let Some(f) = field {
                    read_cell(cell, &f["type"])?
                } else {
                    serde_json::from_str(cell)?
                }
            }
            _ => serde_json::from_str(cell)?,
        });
    }
    Ok(Value::Array(items))
}

#[cfg(test)]
mod tests {
    use super::*;
    use spark_sql_conformance::{Outcome, QueryResult, TypedRows};

    #[test]
    fn batch_boundaries_and_escaped_strings_survive_variant_rewriting() {
        let input = r#" [
            {"id":"q1","ansi":true,"result":{"types":["string","variant"],
              "rows":[["café, \"[1]\"",1.0],["[1.0]",2.00]]}},
            {"id":"q2","ansi":false,"unsupported":"},]"}
        ] "#;
        let replies = batch::<TypedRows>(input.as_bytes()).unwrap();
        assert_eq!(replies.len(), 2);
        let Outcome::Success { result } = &replies[0].outcome else {
            panic!()
        };
        assert_eq!(
            result.rows,
            [
                vec!["café, \"[1]\"".into(), Value::from(1)],
                vec!["[1.0]".into(), Value::from(2)]
            ]
        );
        for malformed in ["{}", "[,]", "[{} {}]", "[{},]", "[{}] []", "[{]"] {
            assert!(array(malformed).is_err(), "{malformed}");
        }
    }

    #[test]
    fn variant_replies_reject_duplicate_fields_before_rewriting_numbers() {
        let valid = r#"{"id":"q","ansi":true,"result":{"types":["variant"],"rows":[[6.12]]}}"#;
        for (field, repeated) in [
            ("\"id\":", r#""id":"other","id":"#),
            ("\"ansi\":", r#""ansi":false,"ansi":"#),
            (
                "\"result\":",
                r#""window_us":[1,0],"window_us":null,"result":"#,
            ),
            ("\"result\":", r#""result":{},"res\u0075lt":"#),
            ("\"types\":", r#""types":[],"types":"#),
            ("\"rows\":", r#""rows":[[0]],"rows":"#),
        ] {
            let reply = valid.replace(field, repeated);
            assert!(observation::<TypedRows>(&reply).is_err(), "{reply}");
        }
    }

    #[test]
    fn nested_variant_cells_keep_precision_and_non_variant_cells_keep_their_type() {
        let reply = r#"{"id":"v","ansi":true,"result":{
            "names":["a","m","s","u","d"],
            "types":[{"type":"array","elementType":"v\u0061riant"},
              {"type":"map","keyType":"string","valueType":"variant"},
              {"type":"struct","fields":[{"name":"price","type":"variant"}]},
              {"type":"union","fields":[{"id":7,"name":"price","type":"variant"}]},"double"],
            "rows":[[[6.12000000000000001,null,{"$variant":null}],
              [["p",{"b":null,"a":6.12000000000000001}]],
              [{"$variant":"6.12000000000000001"}],[7,6.12000000000000001],6.12]]
        }}"#;
        let Outcome::Success { result } = observation::<SqlResult>(reply).unwrap().outcome else {
            panic!()
        };
        assert_eq!(result.rows[0][4], 6.12);
        let result = QueryResult::try_from(result).unwrap();
        for cell in &result.rows[0][..4] {
            assert!(cell.as_deref().unwrap().contains("6.12000000000000001"));
        }
        assert_eq!(
            result.rows[0][1].as_deref(),
            Some(r#"{"p":{"a":6.12000000000000001,"b":null}}"#)
        );
    }

    #[test]
    fn documented_replies_do_not_round_numbers_or_confuse_object_keys_with_tags() {
        let reply = r#"{"id":"x","ansi":false,"result":{"types":["variant"],
            "rows":[[6.12000000000000001],[{"$variant":{"$variant":6.12000000000000001}}],
            [{"$serde_json::private::RawValue":"6.12"}],[{"$serde_json::private::Number":"6.12"}],
            [[{"\u0024serde_json::private::Number":"6.12"}]],
            [null],[{"$variant":null}],[{"$variant":"6.120"}]]}}"#;
        let Outcome::Success { result } = observation::<TypedRows>(reply).unwrap().outcome else {
            panic!()
        };
        let result = QueryResult::try_from(SqlResult {
            names: vec!["v".into()],
            types: result.types,
            rows: result.rows,
        })
        .unwrap();
        let values = result
            .rows
            .iter()
            .map(|r| r[0].as_deref())
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            [
                Some("6.12000000000000001"),
                Some(r#"{"$variant":6.12000000000000001}"#),
                Some(r#"{"$serde_json::private::RawValue":"6.12"}"#),
                Some(r#"{"$serde_json::private::Number":"6.12"}"#),
                Some(r#"[{"$serde_json::private::Number":"6.12"}]"#),
                None,
                Some("null"),
                Some("6.12")
            ]
        );
    }
}
