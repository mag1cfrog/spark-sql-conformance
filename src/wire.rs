//! Keep original VARIANT number tokens in batch and JSON Lines replies.

use serde::de::DeserializeOwned;
use serde_json::{
    Value,
    value::{RawValue, to_raw_value},
};
use spark_sql_conformance::{Observation, SqlResult};
use std::{collections::BTreeMap, io};

type Object<'a> = BTreeMap<String, &'a RawValue>;

pub(super) fn observation<T: DeserializeOwned>(text: &str) -> io::Result<Observation<T>> {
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
    let mut reply: Object = serde_json::from_str(text)?;
    let Some(result) = reply.get("result") else {
        return Ok(None);
    };
    let mut fields: Object = serde_json::from_str(result.get())?;
    let (Some(types), Some(rows)) = (fields.get("types"), fields.get("rows")) else {
        return Ok(None);
    };
    let types: Vec<Value> = serde_json::from_str(types.get())?;
    if !types.iter().any(has_variant) {
        return Ok(None);
    }
    let mut rows: Vec<Vec<Box<RawValue>>> = serde_json::from_str(rows.get())?;
    for row in &mut rows {
        for (raw, ty) in row.iter_mut().zip(&types) {
            if has_variant(ty) {
                *raw = to_raw_value(&read_cell(raw, ty)?)?;
            }
        }
    }
    let exact_rows = to_raw_value(&rows)?;
    fields.insert("rows".into(), &exact_rows);
    let exact_result = to_raw_value(&fields)?;
    reply.insert("result".into(), &exact_result);
    Ok(Some(serde_json::to_string(&reply)?))
}

fn has_variant(ty: &Value) -> bool {
    match ty {
        Value::Array(elements) => elements.iter().any(has_variant),
        Value::Object(fields) => fields.values().any(has_variant),
        _ => ty == "variant",
    }
}

fn read_cell(raw: &RawValue, ty: &Value) -> io::Result<Value> {
    let text = raw.get();
    if text == "null" {
        return Ok(Value::Null);
    }
    if ty == "variant" {
        if text.starts_with('{') {
            let fields: Object = serde_json::from_str(text)?;
            if fields.len() == 1
                && let Some(inner) = fields.get("$variant")
            {
                // Invalid envelopes stay intact for row-level validation.
                if inner.get().starts_with('"') {
                    let raw = serde_json::from_str::<String>(inner.get())?;
                    if let Ok(value) = SqlResult::variant_json(&raw) {
                        return Ok(value);
                    }
                } else if inner.get().starts_with('{') {
                    let object: Object = serde_json::from_str(inner.get())?;
                    if object.len() == 1 && object.contains_key("$variant") {
                        return SqlResult::variant_json(inner.get());
                    }
                }
                return Ok(serde_json::from_str(text)?);
            }
        }
        return SqlResult::variant_json(text);
    }
    if !text.starts_with('[') {
        return Ok(serde_json::from_str(text)?);
    }
    let cells: Vec<&RawValue> = serde_json::from_str(text)?;
    let mut items = Vec::with_capacity(cells.len());
    for (i, cell) in cells.into_iter().enumerate() {
        items.push(match ty["type"].as_str() {
            Some("array") => read_cell(cell, &ty["elementType"])?,
            Some("struct") => read_cell(cell, &ty["fields"][i]["type"])?,
            Some("map") if cell.get().starts_with('[') => {
                let pair: Vec<&RawValue> = serde_json::from_str(cell.get())?;
                if let [k, v] = pair.as_slice() {
                    Value::Array(vec![
                        read_cell(k, &ty["keyType"])?,
                        read_cell(v, &ty["valueType"])?,
                    ])
                } else {
                    serde_json::from_str(cell.get())?
                }
            }
            Some("union") if i == 1 => {
                let field = ty["fields"]
                    .as_array()
                    .and_then(|fields| fields.iter().find(|f| items.first() == f.get("id")));
                if let Some(f) = field {
                    read_cell(cell, &f["type"])?
                } else {
                    serde_json::from_str(cell.get())?
                }
            }
            _ => serde_json::from_str(cell.get())?,
        });
    }
    Ok(Value::Array(items))
}

#[cfg(test)]
mod tests {
    use super::*;
    use spark_sql_conformance::{Outcome, QueryResult, TypedRows};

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
                None,
                Some("null"),
                Some("6.12")
            ]
        );
    }
}
