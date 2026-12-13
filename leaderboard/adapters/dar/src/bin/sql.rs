use dar_sql_check::register;
use datafusion::error::DataFusionError;
use datafusion::{
    datasource::MemTable, execution::SessionStateBuilder, physical_plan::collect,
    prelude::SessionContext,
};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use spark_sql_conformance::{ExecutionError, SparkSuite, arrow_result, leading_sql_condition};

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let sql_error = |err: DataFusionError| match err.find_root() {
        DataFusionError::Execution(msg) | DataFusionError::Plan(msg)
            if let Some(code) = leading_sql_condition(msg) =>
        {
            ExecutionError::condition(code, &err)
        }
        _ => ExecutionError::sql(err),
    };
    let mut ctx = SessionContext::new();
    let report = SparkSuite::all()
        .with_spark_version(dar_sql_check::spark_version()?)
        .with_panic_isolation()
        .with_timeout(std::time::Duration::from_secs(15))
        .run_async(async |case| {
            let options = SparkSqlOptions {
                ansi_mode: case.ansi(),
                session_timezone: case.timezone().into(),
                ..Default::default()
            };
            if case.reset_session() {
                let builder = SessionStateBuilder::new().with_default_features();
                ctx = SessionContext::new_with_state(configure_spark_sql(builder).build());
                for table in case.tables() {
                    let view = plan_query(&ctx, &table.sql, &options)
                        .await
                        .map_err(ExecutionError::input)?;
                    let plan = view
                        .create_physical_plan(&ctx)
                        .await
                        .map_err(ExecutionError::input)?;
                    let schema = plan.schema();
                    let batches = collect(plan, ctx.task_ctx())
                        .await
                        .map_err(ExecutionError::input)?;
                    let input =
                        MemTable::try_new(schema, vec![batches]).map_err(ExecutionError::input)?;
                    register(&ctx, &table.name, input)?
                }
            }
            let query = plan_query(&ctx, case.sql(), &options)
                .await
                .map_err(sql_error)?;
            let plan = query.create_physical_plan(&ctx).await.map_err(sql_error)?;
            let schema = plan.schema();
            let batches = collect(plan, ctx.task_ctx()).await.map_err(sql_error)?;
            case.finish_query();
            Ok(arrow_result!(datafusion::arrow::ipc, schema, batches)?)
        })
        .await?;
    report.print_summary();
    report.write_json("report.json")?;
    report.write_html("report.html")
}
