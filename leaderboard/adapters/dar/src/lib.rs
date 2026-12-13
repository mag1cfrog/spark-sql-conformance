use datafusion::{common::TableReference, datasource::MemTable, prelude::SessionContext};
use spark_sql_conformance::{ExecutionError, SparkVersion};
use std::sync::Arc;

pub fn spark_version() -> std::io::Result<SparkVersion> {
    match std::env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [] => Ok(SparkVersion::default()),
        [version] => version.parse(),
        _ => Err(std::io::Error::other("expected a single Spark version")),
    }
}

// DAR's Spark planner looks up identifiers verbatim. Preserve the fixture
// spelling and make its unquoted lowercase form point to the same provider.
pub fn register(ctx: &SessionContext, name: &str, table: MemTable) -> Result<(), ExecutionError> {
    let provider = Arc::new(table);
    let lower = name.to_ascii_lowercase();
    let names = std::iter::once(name).chain((name != lower).then_some(lower.as_str()));
    for spelling in names.clone() {
        let key = TableReference::bare(spelling);
        if ctx
            .table_exist(key.clone())
            .map_err(ExecutionError::input)?
        {
            return Err(ExecutionError::setup(format!(
                "ambiguous input table name {spelling}"
            )));
        }
    }
    for spelling in names {
        ctx.register_table(TableReference::bare(spelling), provider.clone())
            .map_err(ExecutionError::input)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;

    fn empty() -> MemTable {
        MemTable::try_new(Arc::new(Schema::empty()), vec![vec![]]).unwrap()
    }

    #[tokio::test]
    async fn lookup_keeps_both_spellings_and_rejects_collisions() {
        let ctx = SessionContext::new();
        register(&ctx, "EMP", empty()).unwrap();
        register(&ctx, "testRegression", empty()).unwrap();
        register(&ctx, "dept", empty()).unwrap();
        for name in ["EMP", "emp", "testRegression", "testregression", "dept"] {
            assert!(ctx.table_exist(TableReference::bare(name)).unwrap());
        }
        for name in ["emp", "Emp", "DEPT"] {
            assert!(matches!(
                register(&ctx, name, empty()),
                Err(ExecutionError::Setup(_))
            ));
        }
        assert!(!ctx.table_exist(TableReference::bare("Emp")).unwrap());
        assert!(!ctx.table_exist(TableReference::bare("DEPT")).unwrap());
    }
}
