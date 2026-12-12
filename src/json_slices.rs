//! Borrow JSON members without rounding numbers or interpreting object keys
//! as serde_json's private RawValue or Number tags.

use serde::{Deserialize, de::IgnoredAny};
use std::{collections::BTreeMap, io};

const SPACE: [char; 4] = [' ', '\t', '\r', '\n'];

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

// Let serde_json find each token's end, including escaped strings and nested
// containers. IgnoredAny validates numbers without converting them to f64.
fn take<'a, T: Deserialize<'a>>(rest: &mut &'a str) -> io::Result<(T, &'a str)> {
    let mut stream = serde_json::Deserializer::from_str(rest).into_iter::<T>();
    let item = stream
        .next()
        .ok_or_else(|| invalid("missing JSON value"))??;
    let (raw, suffix) = rest.split_at(stream.byte_offset());
    *rest = suffix.trim_start_matches(SPACE);
    Ok((item, raw))
}

fn members<'a>(
    text: &'a str,
    open: char,
    close: char,
    mut read: impl FnMut(&mut &'a str) -> io::Result<()>,
) -> io::Result<()> {
    let mut rest = text
        .trim_matches(SPACE)
        .strip_prefix(open)
        .and_then(|s| s.strip_suffix(close))
        .ok_or_else(|| invalid("unexpected JSON container"))?
        .trim_start_matches(SPACE);
    if rest.is_empty() {
        return Ok(());
    }
    loop {
        read(&mut rest)?;
        if rest.is_empty() {
            return Ok(());
        }
        rest = rest
            .strip_prefix(',')
            .ok_or_else(|| invalid("expected comma"))?
            .trim_start_matches(SPACE);
    }
}

pub(crate) fn array(text: &str) -> io::Result<Vec<&str>> {
    let mut values = Vec::new();
    members(text, '[', ']', |rest| {
        values.push(take::<IgnoredAny>(rest)?.1);
        Ok(())
    })?;
    Ok(values)
}

pub(crate) fn object(text: &str) -> io::Result<BTreeMap<String, &str>> {
    let mut fields = BTreeMap::new();
    members(text, '{', '}', |rest| {
        let (key, _) = take::<String>(rest)?;
        *rest = rest
            .strip_prefix(':')
            .ok_or_else(|| invalid("expected colon"))?
            .trim_start_matches(SPACE);
        if fields.contains_key(&key) {
            return Err(invalid(&format!("duplicate JSON field {key:?}")));
        }
        fields.insert(key, take::<IgnoredAny>(rest)?.1);
        Ok(())
    })?;
    Ok(fields)
}
