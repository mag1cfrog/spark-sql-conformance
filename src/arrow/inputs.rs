//! One uncompressed IPC stream per Spark input view, shared by Rust and the CLI.

use std::{collections::BTreeMap, io, sync::LazyLock};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{Case, Suite, View};

/// A named input table captured from Spark. Decode with your engine's
/// version of Arrow. Register the name as a SQL identifier using the same
/// case rules your engine applies to tables in queries.
#[derive(Debug, Clone)]
pub struct ArrowTable {
    pub name: String,
    ipc: Vec<u8>,
}

impl ArrowTable {
    /// One uncompressed Arrow IPC stream, including the schema for empty tables.
    pub fn ipc(&self) -> &[u8] {
        &self.ipc
    }
}

/// Read a Spark input table with the engine's Arrow IPC module. The
/// returned schema and batches use that module's Arrow version. A read
/// failure marks the current session setup as failed.
///
/// ```
/// use spark_sql_conformance::{ArrowTable, ExecutionError, arrow_input};
/// use arrow_array::RecordBatch;
/// use arrow_schema::SchemaRef;
///
/// fn load(
///     tables: &[ArrowTable],
///     mut register: impl FnMut(&str, SchemaRef, Vec<RecordBatch>) -> std::io::Result<()>,
/// ) -> Result<(), ExecutionError> {
///     for table in tables {
///         let (schema, batches) = arrow_input!(arrow_ipc, table)?;
///         register(&table.name, schema, batches).map_err(ExecutionError::setup)?;
///     }
///     Ok(())
/// }
/// ```
#[macro_export]
macro_rules! arrow_input {
    ($ipc:path, $table:expr $(,)?) => {{
        use $ipc as engine_ipc;
        engine_ipc::reader::StreamReader::try_new(($table).ipc(), ::std::option::Option::None)
            .and_then(|reader| {
                let schema = reader.schema();
                reader
                    .collect::<::std::result::Result<::std::vec::Vec<_>, _>>()
                    .map(|batches| (schema, batches))
            })
            .map_err($crate::ExecutionError::setup)
    }};
}

#[derive(Deserialize, Serialize)]
struct EncodedTable {
    name: String,
    ipc_base64: String,
}

type Bundle = BTreeMap<String, Vec<EncodedTable>>;
static INPUTS: LazyLock<serde_json::Result<Bundle>> =
    LazyLock::new(|| serde_json::from_str(include_str!("../../fixtures/arrow-inputs.json")));

fn lookup(
    version: &str,
    timezone: &str,
    ansi: bool,
    views: &[View],
) -> io::Result<(&'static str, &'static [EncodedTable])> {
    // Include the entire ordered setup. A view can depend on earlier views.
    let definitions: Vec<_> = views.iter().map(|v| (&v.name, &v.sql)).collect();
    let bytes = serde_json::to_vec(&(version, timezone, ansi, definitions))?;
    let digest: String = Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let inputs = INPUTS
        .as_ref()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let (key, tables) = inputs
        .get_key_value(&digest)
        .filter(|(_, tables)| {
            tables
                .iter()
                .map(|t| &t.name)
                .eq(views.iter().map(|v| &v.name))
        })
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "missing or stale Arrow inputs {digest}. Rebuild fixtures/arrow-inputs.json"
                ),
            )
        })?;
    Ok((key, tables))
}

pub(crate) fn load(
    version: &str,
    timezone: &str,
    ansi: bool,
    views: Vec<View>,
) -> io::Result<Vec<ArrowTable>> {
    if views.is_empty() {
        return Ok(vec![]);
    }
    let (_, tables) = lookup(version, timezone, ansi, &views)?;
    tables
        .iter()
        .map(|table| {
            let ipc = STANDARD
                .decode(&table.ipc_base64)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            Ok(ArrowTable {
                name: table.name.clone(),
                ipc,
            })
        })
        .collect()
}

// Send and fingerprint only the streams used by the selected cases. Consecutive
// queries with the same setup share a single lookup and a single wire entry.
pub(crate) fn selection<'a, T: 'a>(
    suite: &Suite<T>,
    cases: impl Iterator<Item = &'a Case<T>>,
    mut visit: impl FnMut(&Case<T>, Option<&str>),
) -> io::Result<Value> {
    let mut groups = BTreeMap::new();
    let mut previous: Option<&Case<T>> = None;
    let mut id = None;
    for case in cases {
        if previous.is_none_or(|p| p.ansi != case.ansi || p.views != case.views) {
            let views = suite.input_views(case);
            id = if views.is_empty() {
                None
            } else {
                let (key, tables) =
                    lookup(&suite.spark_version, &suite.timezone, case.ansi, &views)?;
                groups.insert(key, tables);
                Some(key)
            };
        }
        visit(case, id);
        previous = Some(case);
    }
    Ok(json!(groups))
}

pub(crate) fn request<T>(suite: &Suite<T>) -> io::Result<Value> {
    let mut cases = Vec::with_capacity(suite.cases.len());
    let inputs = selection(suite, suite.cases.iter(), |case, id| {
        let mut query = json!({"id": case.id, "ansi": case.ansi, "sql": case.sql});
        if let Some(id) = id {
            query["input_id"] = json!(id);
        }
        cases.push(query);
    })?;
    Ok(json!({"input_mode": "arrow", "tables": {}, "arrow_inputs": inputs, "cases": cases}))
}
