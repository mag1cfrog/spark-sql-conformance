//! Execute all collections with one callback. The engine owns its sessions.

use std::{fmt::Display, io, sync::OnceLock, time::SystemTime};

use serde::Serialize;
use serde_json::Value;

use crate::{
    Comparison, Expectation, FloatTolerance, InputMode, Observation, Outcome, Profile, RunReport,
    SetupFailure, SparkVersion, SqlResult, Suite, SuiteReport, View, window::micros,
};

/// One query and the complete ordered list of tables it needs. Only the
/// checker has the Spark answer.
#[derive(Debug)]
pub struct SparkCase<'a, T = View> {
    id: &'a str,
    sql: &'a str,
    ansi: bool,
    timezone: &'a str,
    spark_version: SparkVersion,
    tables: &'a [T],
    reset_session: bool,
    started: &'a OnceLock<SystemTime>,
    finished: &'a OnceLock<SystemTime>,
}

// Copy the references without requiring the tables themselves to be Copy.
impl<T> Copy for SparkCase<'_, T> {}
impl<T> Clone for SparkCase<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, T> SparkCase<'a, T> {
    pub fn id(&self) -> &'a str {
        self.id
    }
    /// Read the SQL immediately before execution. The first read starts
    /// the time window used to compare CURRENT_TIME and UNIX_TIMESTAMP.
    pub fn sql(&self) -> &'a str {
        self.started.get_or_init(SystemTime::now);
        self.sql
    }

    /// End the clock window before converting results. By default the
    /// window ends when the callback returns.
    pub fn finish_query(&self) {
        self.finished.get_or_init(SystemTime::now);
    }

    fn window(&self) -> Option<[u64; 2]> {
        Some([
            micros(*self.started.get()?)?,
            micros(*self.finished.get()?)?,
        ])
    }
    pub fn ansi(&self) -> bool {
        self.ansi
    }
    /// Spark release used as the reference for this query.
    pub fn spark_version(&self) -> SparkVersion {
        self.spark_version
    }
    pub fn timezone(&self) -> &'a str {
        self.timezone
    }

    /// True on the first query and whenever a collection, ANSI mode or
    /// view definition changes. Clear old views even if tables is empty.
    pub fn reset_session(&self) -> bool {
        self.reset_session
    }

    /// Register these inputs in order after each reset. By default they
    /// are SQL views. With `with_arrow_inputs` they are Arrow IPC streams.
    pub fn tables(&self) -> &'a [T] {
        self.tables
    }
}

/// A recoverable failure in one callback. A SQL error is compared against
/// Spark. Setup, unsupported and runner errors always count as failures.
#[derive(Debug)]
pub enum ExecutionError {
    Sql {
        message: String,
        condition: Option<String>,
        types: Vec<Value>,
    },
    Setup(String),
    Input(String),
    Engine(String),
    Timeout(String),
    Unsupported(String),
    Runner(String),
}

/// Return the Spark condition at the start of a SQL error message.
/// Ignore bracketed text elsewhere, including SQL quoted in a diagnostic.
pub fn leading_sql_condition(message: &str) -> Option<&str> {
    let (code, _) = message.strip_prefix('[')?.split_once(']')?;
    (!code.is_empty()
        && code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.')))
    .then_some(code)
}

impl ExecutionError {
    /// Report an engine error exactly as returned. A leading Spark
    /// condition in square brackets is recognized automatically.
    pub fn sql(error: impl Display) -> Self {
        let message = error.to_string();
        let condition = leading_sql_condition(&message).map(str::to_owned);
        Self::Sql {
            message,
            condition,
            types: vec![],
        }
    }

    /// Map a structured engine error to its Spark condition. Keep the
    /// original message in the report alongside the condition.
    pub fn condition(code: impl Into<String>, error: impl Display) -> Self {
        Self::Sql {
            message: error.to_string(),
            condition: Some(code.into()),
            types: vec![],
        }
    }

    /// Include the executed plan's Spark types if planning succeeded.
    pub fn with_types(mut self, types: impl Into<Vec<Value>>) -> Self {
        if let Self::Sql { types: current, .. } = &mut self {
            *current = types.into();
        }
        self
    }

    /// The engine rejected the setup SQL or input data type. This counts
    /// against compatibility for each query sharing the failed setup.
    pub fn input(error: impl Display) -> Self {
        Self::Input(error.to_string())
    }
    /// An engine fault invalidates the current session.
    pub fn engine(error: impl Display) -> Self {
        Self::Engine(error.to_string())
    }
    /// Cancel the query and start the next one with a fresh session.
    pub fn timeout(error: impl Display) -> Self {
        Self::Timeout(error.to_string())
    }
    /// Harness failure during setup. Skip the remaining queries that
    /// share it and report runner errors. Use [Self::input] for rejection.
    pub fn setup(error: impl Display) -> Self {
        Self::Setup(error.to_string())
    }
    pub fn unsupported(error: impl Display) -> Self {
        Self::Unsupported(error.to_string())
    }
    pub fn runner(error: impl Display) -> Self {
        Self::Runner(error.to_string())
    }
}

// Execution and view registration can return the same engine error type.
// Only errors explicitly marked as SQL may satisfy a Spark condition.
impl From<io::Error> for ExecutionError {
    fn from(error: io::Error) -> Self {
        Self::runner(error)
    }
}

impl From<serde_json::Error> for ExecutionError {
    fn from(error: serde_json::Error) -> Self {
        Self::runner(error)
    }
}

type LoadTables<T> = fn(&str, &str, bool, Vec<View>) -> io::Result<Vec<T>>;

/// A query selection across the bundled collections. Defaults to Full on Spark 4.2.0.
/// Empty selections fail before the engine receives any query.
#[derive(Debug)]
#[must_use]
pub struct SparkSuite<T = View> {
    collection: Option<&'static str>,
    version: SparkVersion,
    comparison: Comparison,
    id: Option<String>,
    ansi: Option<bool>,
    mode: InputMode,
    isolation: crate::isolation::Isolation,
    load: LoadTables<T>,
}

impl Default for SparkSuite {
    fn default() -> Self {
        Self {
            collection: None,
            version: SparkVersion::default(),
            comparison: Comparison::default(),
            id: None,
            ansi: None,
            mode: InputMode::Sql,
            isolation: Default::default(),
            load: |_, _, _, views| Ok(views),
        }
    }
}

impl SparkSuite {
    pub fn all() -> Self {
        Self::default()
    }
    pub fn registered() -> Self {
        Self {
            collection: Some("registered"),
            ..Self::all()
        }
    }
    pub fn documented() -> Self {
        Self {
            collection: Some("documented"),
            ..Self::all()
        }
    }
    pub fn apache() -> Self {
        Self {
            collection: Some("apache"),
            ..Self::all()
        }
    }

    /// Check standalone SQL regressions in both ANSI modes.
    pub fn regressions() -> Self {
        Self {
            collection: Some("regressions"),
            ..Self::all()
        }
    }

    /// Supply Spark's materialized input tables to the callback. Only
    /// setup changes. Execute the original query SQL in the engine.
    #[cfg(feature = "arrow")]
    pub fn with_arrow_inputs(self) -> SparkSuite<crate::ArrowTable> {
        SparkSuite {
            collection: self.collection,
            version: self.version,
            comparison: self.comparison,
            id: self.id,
            ansi: self.ansi,
            mode: InputMode::Arrow,
            isolation: self.isolation,
            load: crate::arrow::inputs::load,
        }
    }
}

impl<T> SparkSuite<T> {
    /// Select the Spark release for all queries, answers and input tables.
    ///
    /// ```
    /// use spark_sql_conformance::{SparkSuite, SparkVersion};
    /// let suite = SparkSuite::all().with_spark_version(SparkVersion::V4_3);
    /// ```
    pub fn with_spark_version(mut self, version: SparkVersion) -> Self {
        self.version = version;
        self
    }

    pub fn with_profile(mut self, profile: Profile) -> Self {
        self.comparison.profile = profile;
        self
    }

    /// Allow bounded rounding differences in scalar FLOAT and DOUBLE columns.
    /// The default is exact. The tolerance is part of the baseline identity.
    pub fn with_float_tolerance(mut self, tolerance: FloatTolerance) -> Self {
        self.comparison.float_tolerance = tolerance;
        self
    }
    pub fn with_case(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }
    pub fn with_ansi(mut self, ansi: bool) -> Self {
        self.ansi = Some(ansi);
        self
    }

    /// Catch unwinding panics from the callback as engine errors. Discard
    /// the previous session when the next case requests a reset. Aborts
    /// and native crashes require an external process.
    pub fn with_panic_isolation(mut self) -> Self {
        self.isolation.catch_panics = true;
        self
    }

    /// Drop a pending callback after this duration, including setup.
    /// Synchronous work cannot be interrupted. Late results count as
    /// timeouts once control returns. Use a CLI worker for a hard limit.
    pub fn with_timeout(mut self, limit: std::time::Duration) -> Self {
        self.isolation.timeout = Some(limit);
        self
    }

    /// Run a synchronous executor returning SqlResult or ArrowResult.
    pub fn run<R>(
        &self,
        mut execute: impl FnMut(SparkCase<'_, T>) -> Result<R, ExecutionError>,
    ) -> io::Result<RunReport>
    where
        R: TryInto<SqlResult>,
        R::Error: Display,
    {
        pollster::block_on(self.run_async(async |case| execute(case)))
    }

    /// Run in fixture order on the caller's runtime. Use a mutable session
    /// across calls and replace it when [SparkCase::reset_session] is true.
    pub async fn run_async<R>(
        &self,
        mut execute: impl AsyncFnMut(SparkCase<'_, T>) -> Result<R, ExecutionError>,
    ) -> io::Result<RunReport>
    where
        R: TryInto<SqlResult>,
        R::Error: Display,
    {
        let mut reports = vec![];
        let includes = |name| self.collection.is_none_or(|selected| selected == name);
        if includes("registered") {
            self.collect(
                "registered",
                self.version.registered_queries()?,
                &mut execute,
                &mut reports,
            )
            .await?;
        }
        if includes("documented") {
            self.collect(
                "documented",
                self.version.documented_examples()?,
                &mut execute,
                &mut reports,
            )
            .await?;
        }
        if includes("apache") {
            self.collect(
                "apache",
                self.version.apache_queries()?,
                &mut execute,
                &mut reports,
            )
            .await?;
        }
        if includes("regressions") {
            self.collect(
                "regressions",
                self.version.regression_queries()?,
                &mut execute,
                &mut reports,
            )
            .await?;
        }
        RunReport::from_suites(reports)
    }

    async fn collect<E, R>(
        &self,
        name: &str,
        mut suite: Suite<E>,
        execute: &mut impl AsyncFnMut(SparkCase<'_, T>) -> Result<R, ExecutionError>,
        reports: &mut Vec<SuiteReport>,
    ) -> io::Result<()>
    where
        E: Expectation + Serialize,
        E::Output: TryFrom<SqlResult, Error = io::Error> + Serialize,
        R: TryInto<SqlResult>,
        R::Error: Display,
    {
        suite.cases.retain(|case| {
            self.comparison.profile.includes(case)
                && self.ansi.is_none_or(|a| a == case.ansi)
                && self.id.as_ref().is_none_or(|id| id == &case.id)
        });
        if suite.cases.is_empty() {
            return Ok(());
        }
        let mut tables = Vec::new();
        let mut state = Session::default();
        let mut observations = Vec::with_capacity(suite.cases.len());
        let start = SystemTime::now();
        for (i, case) in suite.cases.iter().enumerate() {
            let reset_session = std::mem::take(&mut state.reset)
                || i == 0
                || case.ansi != suite.cases[i - 1].ansi
                || case.views != suite.cases[i - 1].views;
            if reset_session {
                tables = (self.load)(
                    &suite.spark_version,
                    &suite.timezone,
                    case.ansi,
                    suite.input_views(case),
                )?;
                state.blocked = None;
            }
            let started = OnceLock::new();
            let finished = OnceLock::new();
            let input = SparkCase {
                started: &started,
                finished: &finished,
                id: &case.id,
                sql: &case.sql,
                ansi: case.ansi,
                timezone: &suite.timezone,
                spark_version: self.version,
                tables: &tables,
                reset_session,
            };
            let outcome = if let Some(block) = state.blocked {
                state.blocked_outcome(block)
            } else {
                let result = self.isolation.run(async { execute(input).await }).await;
                input.finish_query();
                match result {
                    Ok(result) => result
                        .try_into()
                        .map_err(|e| io::Error::other(e.to_string()))
                        .and_then(SqlResult::into_outcome)
                        .unwrap_or_else(|e| Outcome::RunnerError {
                            reason: e.to_string(),
                        }),
                    Err(error) => state.failure(input, error),
                }
            };
            observations.push(Observation {
                id: case.id.clone(),
                ansi: case.ansi,
                window_us: if state.blocked.is_some() {
                    None
                } else {
                    input.window()
                },
                outcome,
            });
        }
        let mut report = SuiteReport::check(
            name,
            suite,
            self.comparison,
            self.mode,
            &observations,
            start..=SystemTime::now(),
        )?;
        report.setup_failures = state.failures;
        report.sql_diagnostics = state.diagnostics;
        reports.push(report);
        Ok(())
    }
}

/// Original SQL error retained when a condition was extracted or supplied.
#[derive(Debug, Serialize)]
pub struct SqlDiagnostic {
    pub id: String,
    pub ansi: bool,
    pub message: String,
    pub condition: String,
}

#[derive(Clone, Copy)]
enum Block {
    Runner,
    Input,
}

#[derive(Default)]
struct Session {
    reset: bool,
    blocked: Option<Block>,
    failures: Vec<SetupFailure>,
    diagnostics: Vec<SqlDiagnostic>,
}

impl Session {
    fn block<T>(
        &mut self,
        case: SparkCase<'_, impl Sized>,
        reason: String,
        block: Block,
    ) -> Outcome<T> {
        self.blocked = Some(block);
        self.failures.push(SetupFailure {
            first_case: case.id.into(),
            ansi: case.ansi,
            reason,
            affected_cases: 0,
        });
        self.blocked_outcome(block)
    }

    fn blocked_outcome<T>(&mut self, block: Block) -> Outcome<T> {
        let group = self
            .failures
            .last_mut()
            .expect("a blocked session has a setup failure");
        group.affected_cases += 1;
        let reason = format!("setup failed at {}: {}", group.first_case, group.reason);
        match block {
            Block::Input => Outcome::InputError { reason },
            Block::Runner => Outcome::RunnerError { reason },
        }
    }

    fn failure<T>(&mut self, case: SparkCase<'_, impl Sized>, error: ExecutionError) -> Outcome<T> {
        match error {
            ExecutionError::Engine(reason) => {
                self.reset = true;
                Outcome::EngineError { reason }
            }
            ExecutionError::Timeout(reason) => {
                self.reset = true;
                Outcome::Timeout { reason }
            }
            ExecutionError::Setup(reason) => self.block(case, reason, Block::Runner),
            ExecutionError::Input(reason) => self.block(case, reason, Block::Input),
            ExecutionError::Unsupported(reason) => Outcome::Unsupported { reason },
            ExecutionError::Runner(reason) => Outcome::RunnerError { reason },
            ExecutionError::Sql {
                message,
                condition,
                types,
            } => {
                match crate::condition::resolve(
                    case.id,
                    case.ansi,
                    message,
                    condition,
                    &mut self.diagnostics,
                ) {
                    Ok(error) => Outcome::Failure { error, types },
                    Err(reason) => Outcome::RunnerError {
                        reason: reason.into(),
                    },
                }
            }
        }
    }
}
