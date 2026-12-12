//! An IPC stream separates the engine's Arrow types from the checker's.

use std::io;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_schema::SchemaRef;

use crate::{FromArrow, Outcome};

/// The schema and rows of one executed query, independent of the caller's
/// Arrow crate version. Use [crate::arrow_result!] with Rust record batches
/// or [Self::from_ipc] with an existing IPC stream.
#[derive(Debug)]
pub struct ArrowResult {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl ArrowResult {
    /// Read one uncompressed Arrow IPC stream. A schema without batches is
    /// a valid empty result. A second stream or trailing data is an error.
    pub fn from_ipc(bytes: impl Into<Vec<u8>>) -> io::Result<Self> {
        let mut buffer = Buffer::from(bytes.into());
        let mut reader = StreamDecoder::new();
        let mut batches = Vec::new();
        while !buffer.is_empty() {
            if let Some(batch) = reader.decode(&mut buffer).map_err(io::Error::other)? {
                batches.push(batch);
            }
        }
        reader.finish().map_err(io::Error::other)?;
        let schema = reader.schema().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "missing Arrow IPC schema")
        })?;
        Ok(Self { schema, batches })
    }

    /// Convert the result for a single suite. The suite infers the output type.
    pub fn into_outcome<T: FromArrow>(self) -> io::Result<Outcome<T>> {
        Outcome::from_arrow(&self.schema, &self.batches).map_err(io::Error::other)
    }
}

/// Collect batches using the engine's IPC writer. Pass the IPC module
/// (such as `datafusion::arrow::ipc`), the executed schema, and the batches.
/// The schema is required even when the engine returns no batches.
/// A batch may tighten top-level nullability. Names, order and data types
/// must match. The stream uses the supplied schema's metadata.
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
            let mut writer =
                engine_ipc::writer::StreamWriter::try_new(::std::vec::Vec::new(), schema)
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
                    if field.name() != declared.name()
                        || field.data_type() != declared.data_type()
                        || (field.is_nullable() && !declared.is_nullable())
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
