//! An IPC stream separates the engine's Arrow types from the checker's.

use std::io;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_schema::SchemaRef;

use serde_json::Value;

use crate::{Outcome, SqlResult};

/// The schema and rows of one executed query, independent of the caller's
/// Arrow crate version. Use [crate::arrow_result!] with Rust record batches
/// or [Self::from_ipc] with an existing IPC stream.
#[derive(Debug)]
pub struct ArrowResult {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    types: Option<Vec<Value>>,
}

impl ArrowResult {
    /// Read one uncompressed Arrow IPC stream. A schema without batches is
    /// a valid empty result. A second stream or trailing data is an error.
    pub fn from_ipc(bytes: impl Into<Vec<u8>>) -> io::Result<Self> {
        let stream = Buffer::from(bytes.into());
        let mut buffer = stream.clone();
        let mut reader = StreamDecoder::new();
        let mut batches = Vec::new();
        while !buffer.is_empty() {
            if let Some(batch) = reader.decode(&mut buffer).map_err(io::Error::other)? {
                batches.push(batch);
            }
        }
        // Arrow 58's push decoder only processes a zero-length body on
        // the next read. At a clean EOF, supply the optional end marker
        // only after verifying it cannot complete a truncated message.
        if reader.finish().is_err() && ends_with_empty_body(&stream) {
            let mut end = Buffer::from(vec![0_u8; 4]);
            if let Some(batch) = reader.decode(&mut end).map_err(io::Error::other)? {
                batches.push(batch);
                reader.decode(&mut end).map_err(io::Error::other)?;
            }
        }
        reader.finish().map_err(io::Error::other)?;
        let schema = reader.schema().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "missing Arrow IPC schema")
        })?;
        Ok(Self {
            schema,
            batches,
            types: None,
        })
    }

    /// Provide Spark JSON types from the executed plan when Arrow omits
    /// logical information such as TIME precision, string collations or
    /// interval qualifiers. Use `"string collate UTF8_LCASE"` for a UTF-8
    /// column if the executed plan declares that collation.
    /// Supply one entry per column. Use `serde_json::Value::Null` to keep
    /// a column's inferred type.
    /// The checker validates these against the schema and the actual values.
    pub fn with_types(mut self, types: impl Into<Vec<Value>>) -> Self {
        self.types = Some(types.into());
        self
    }

    /// Convert once without choosing a reference collection.
    pub fn into_sql_result(self) -> io::Result<SqlResult> {
        SqlResult::convert(
            &self.schema,
            &self.batches,
            self.types.as_deref(),
            super::TypeMode::Preserve,
        )
        .map_err(io::Error::other)
    }

    /// Convert the result for a single suite. The suite infers the output type.
    pub fn into_outcome<T: TryFrom<SqlResult, Error = io::Error>>(self) -> io::Result<Outcome<T>> {
        self.into_sql_result()?.into_outcome()
    }
}

fn ends_with_empty_body(mut bytes: &[u8]) -> bool {
    while !bytes.is_empty() {
        let header = bytes.strip_prefix(&[0xff; 4]).unwrap_or(bytes);
        let Some((size, rest)) = header.split_first_chunk::<4>() else {
            return false;
        };
        let Some((metadata, rest)) = rest.split_at_checked(u32::from_le_bytes(*size) as usize)
        else {
            return false;
        };
        let Ok(message) = arrow_ipc::root_as_message(metadata) else {
            return false;
        };
        let Ok(len) = usize::try_from(message.bodyLength()) else {
            return false;
        };
        if rest.is_empty() {
            return len == 0;
        }
        let Some(tail) = rest.get(len..) else {
            return false;
        };
        bytes = tail;
    }
    false
}

/// Collect batches using the engine's IPC writer. Pass the IPC module
/// (such as `datafusion::arrow::ipc`), the executed schema, and the batches.
/// The schema is required even when the engine returns no batches.
/// Names, order and data types must match. The stream uses the supplied
/// metadata and allows top-level nulls, which Spark compares as row values.
///
/// ```
/// use std::sync::Arc;
/// use arrow_array::{ArrayRef, Int64Array, RecordBatch};
/// use spark_sql_conformance::{arrow_result, registered_queries};
///
/// let mut suite = registered_queries()?;
/// suite.cases.retain(|c| c.id == "empty_rollup");
/// let batch = RecordBatch::try_from_iter([
///     ("n", Arc::new(Int64Array::from(vec![0])) as ArrayRef),
///     ("total", Arc::new(Int64Array::from(vec![None]))),
/// ])?;
/// let report = suite.run(|_| {
///     arrow_result!(arrow_ipc, batch.schema(), [&batch])?.into_outcome()
/// })?;
/// assert_eq!(report.passed(), 2);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[macro_export]
macro_rules! arrow_result {
    ($ipc:path, $schema:expr, $batches:expr $(,)?) => {{
        use $ipc as engine_ipc;
        let schema = &$schema;
        let batches = $batches;
        (|| -> ::std::io::Result<$crate::ArrowResult> {
            // A plan may disagree with a batch about top-level nullability.
            // Keep actual nulls even when the planner ruled them out.
            let mut stream_schema = schema.as_ref().clone();
            stream_schema.fields = schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect();
            let mut writer =
                engine_ipc::writer::StreamWriter::try_new(::std::vec::Vec::new(), &stream_schema)
                    .map_err(::std::io::Error::other)?;
            for (index, batch) in ::std::iter::IntoIterator::into_iter(batches).enumerate() {
                let fields = batch.schema_ref().fields();
                if fields.len() != schema.fields().len() {
                    return Err(::std::io::Error::new(
                        ::std::io::ErrorKind::InvalidData,
                        ::std::format!(
                            "batch {index} has {} fields, expected {}",
                            fields.len(),
                            schema.fields().len()
                        ),
                    ));
                }
                for (column, (field, declared)) in fields.iter().zip(schema.fields()).enumerate() {
                    if field.name() != declared.name() || field.data_type() != declared.data_type()
                    {
                        return Err(::std::io::Error::new(
                            ::std::io::ErrorKind::InvalidData,
                            ::std::format!(
                                "batch {index} column {column} has {field:?}, expected {declared:?}"
                            ),
                        ));
                    }
                }
                writer.write(&batch).map_err(::std::io::Error::other)?;
            }
            $crate::ArrowResult::from_ipc(writer.into_inner().map_err(::std::io::Error::other)?)
        })()
    }};
}

impl TryFrom<ArrowResult> for SqlResult {
    type Error = io::Error;
    fn try_from(value: ArrowResult) -> io::Result<Self> {
        value.into_sql_result()
    }
}
