//! Run an external SQL engine with one JSON batch on stdin and one on stdout.
//! Only the checker reads the reference results. See adapters/run_pyspark.py.

mod baseline;
mod condition;
mod json_slices;
mod stream;
mod window;
mod wire;

use std::error::Error;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::{Command, ExitCode, Stdio};
use std::time::{Duration, SystemTime};

use baseline::Baseline;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;

use spark_sql_conformance::{
    Case, Expectation, FailureKind, FloatTolerance, InputMode, Observation, Outcome, Profile,
    REPORT_VERSION, RunReport, SparkVersion, SqlDiagnostic, SqlResult, Suite, SuiteReport,
    leading_sql_condition,
};

enum Executor {
    Reference,
    External {
        program: OsString,
        args: Vec<OsString>,
    },
}

impl Executor {
    fn command(&self, spark_version: &str) -> Command {
        match self {
            Self::Reference => {
                // cargo install copies the binary alone. Pass the bundled source
                // as an argument so stdin remains available for the query batch.
                let mut command = Command::new("uv");
                command.args([
                    "run",
                    "--no-project",
                    "--with",
                    &format!("pyspark=={spark_version}"),
                    "python",
                    "-I",
                    "-c",
                    include_str!("../adapters/run_pyspark.py"),
                ]);
                command
            }
            Self::External { program, args } => {
                let mut command = Command::new(program);
                command.args(args);
                command
            }
        }
    }
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Format {
    #[default]
    Text,
    Json,
    Html,
}

#[derive(Default)]
struct Options {
    version: SparkVersion,
    inputs: InputMode,
    profile: Profile,
    tolerance: FloatTolerance,
    format: Format,
    id: Option<String>,
    ansi: Option<bool>,
    stream_timeout: Option<Duration>,
}

impl Options {
    fn includes<T: Expectation>(&self, case: &Case<T>) -> bool {
        self.profile.includes(case)
            && self.id.as_ref().is_none_or(|id| id == &case.id)
            && self.ansi.is_none_or(|ansi| ansi == case.ansi)
    }
}

// Adapters can use one result shape across collections. Keep accepting
// responses from existing executors, including the bundled Spark capture.
#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Reply<T> {
    Common(SqlResult),
    Arrow {
        ipc_base64: String,
        types: Option<Vec<serde_json::Value>>,
    },
    Legacy(T),
}

#[cfg(feature = "arrow")]
fn decode_ipc(encoded: String, types: Option<Vec<serde_json::Value>>) -> io::Result<SqlResult> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use spark_sql_conformance::ArrowResult;

    let bytes = STANDARD
        .decode(encoded)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let result = ArrowResult::from_ipc(bytes)?;
    match types {
        Some(types) => result.with_types(types),
        None => result,
    }
    .into_sql_result()
}

fn normalize<T: TryFrom<SqlResult, Error = io::Error>>(
    observation: wire::Response<Reply<T>>,
    diagnostics: &mut Vec<SqlDiagnostic>,
) -> io::Result<Observation<T>> {
    let wire::Response {
        condition,
        id,
        ansi,
        window_us,
        outcome,
    } = observation;
    if condition.is_some() && !matches!(outcome, Outcome::Failure { .. }) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "condition requires a SQL error",
        ));
    }
    let outcome = match outcome {
        Outcome::Success { result } => match result {
            Reply::Legacy(rows) => Outcome::Success { result: rows },
            Reply::Common(rows) => {
                rows.into_outcome()
                    .unwrap_or_else(|error| Outcome::RunnerError {
                        reason: error.to_string(),
                    })
            }
            Reply::Arrow { ipc_base64, types } => {
                #[cfg(not(feature = "arrow"))]
                {
                    let _ = (ipc_base64, types);
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "Arrow IPC replies require building the CLI with --features arrow",
                    ));
                }
                #[cfg(feature = "arrow")]
                decode_ipc(ipc_base64, types)
                    .and_then(SqlResult::into_outcome)
                    .unwrap_or_else(|error| Outcome::RunnerError {
                        reason: format!("Arrow IPC result: {error}"),
                    })
            }
        },
        Outcome::Failure { error, types } => {
            let error = condition::resolve(&id, ansi, error, condition, diagnostics)
                .map_err(|message| io::Error::new(io::ErrorKind::InvalidData, message))?;
            Outcome::Failure { error, types }
        }
        Outcome::Unsupported { reason } => Outcome::Unsupported { reason },
        Outcome::InputError { reason } => Outcome::InputError { reason },
        Outcome::EngineError { reason } => Outcome::EngineError { reason },
        Outcome::Timeout { reason } => Outcome::Timeout { reason },
        Outcome::RunnerError { reason } => Outcome::RunnerError { reason },
    };
    Ok(Observation {
        id,
        ansi,
        window_us,
        outcome,
    })
}

struct Batch {
    output: Vec<u8>,
    window: std::ops::RangeInclusive<SystemTime>,
}

fn batch(mut command: Command, input: Vec<u8>) -> Result<Batch, Box<dyn Error>> {
    // Only the adapter's lifetime can contain a reported query window.
    let start = SystemTime::now();
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|error| format!("could not start {:?}: {error}", command.get_program()))?;
    let mut stdin = child.stdin.take().ok_or("missing adapter stdin")?;
    // Drain stdout while sending the batch, even if both exceed the pipe buffers.
    let writer = std::thread::spawn(move || stdin.write_all(&input));
    let output = child.wait_with_output()?;
    let end = SystemTime::now();
    let sent = writer.join().map_err(|_| "adapter input thread failed")?;
    if !output.status.success() {
        return Err(format!("adapter exited with {}", output.status).into());
    }
    sent?;
    Ok(Batch {
        output: output.stdout,
        window: start..=end,
    })
}

fn run<E: Expectation + Serialize>(
    executor: &Executor,
    name: &'static str,
    mut suite: Suite<E>,
    options: &Options,
    baseline: Option<&Baseline>,
) -> Result<Option<SuiteReport>, Box<dyn Error>>
where
    E::Output: DeserializeOwned + Serialize + TryFrom<SqlResult, Error = std::io::Error>,
{
    suite.cases.retain(|case| options.includes(case));
    if suite.cases.is_empty() {
        return Ok(None);
    }
    let comparison = options.profile.with_float_tolerance(options.tolerance);
    if let Some(previous) = baseline {
        let suite_sha256 = options.inputs.suite_sha256(&suite, comparison)?;
        previous.check(name, &suite, &suite_sha256)?;
    }
    let request = options.inputs.request(&suite, name)?;
    let mut command = executor.command(&suite.spark_version);
    let stream = if options.stream_timeout.is_some() {
        "1"
    } else {
        "0"
    };
    command.env("SPARK_SQL_CONFORMANCE_STREAM", stream);
    let mut diagnostics = Vec::new();
    let (observations, window) = if let Some(limit) = options.stream_timeout {
        let start = SystemTime::now();
        let observations = stream::run(&mut command, request, limit, &mut diagnostics)?;
        (observations, start..=SystemTime::now())
    } else {
        let input = serde_json::to_vec(&request)?;
        drop(request);
        let batch = batch(command, input)?;
        let observations = wire::batch(&batch.output)?
            .into_iter()
            .map(|obs| normalize(obs, &mut diagnostics))
            .collect::<io::Result<Vec<_>>>()?;
        (observations, batch.window)
    };
    let check = if options.format == Format::Html {
        SuiteReport::check
    } else {
        SuiteReport::check_summary
    };
    let mut report = check(
        name,
        suite,
        comparison,
        options.inputs,
        &observations,
        window,
    )?;
    report.sql_diagnostics = diagnostics;
    Ok(Some(report))
}

fn usage() -> String {
    let versions = SparkVersion::ALL
        .iter()
        .map(SparkVersion::to_string)
        .collect::<Vec<_>>()
        .join("|");
    let default = SparkVersion::default();
    format!("usage: spark-sql-conformance reference [OPTIONS]
       spark-sql-conformance run [OPTIONS] -- PROGRAM [ARGS...]
       spark-sql-conformance --python-helper > spark_sql_conformance.py
       spark-sql-conformance [OPTIONS] PROGRAM [ARGS...]

  --suite registered|documented|apache|regressions|all    Both commands default to all
  --spark-version VERSION                      {versions}. Default {default}.
  --profile data|schema|full                   Default full. Data ignores top-level names.
                                               Data and schema skip expected SQL errors.
  --float-atol N                               Absolute float tolerance for run. Default 0.
  --float-rtol N                               Relative to the Spark value. Default 0.
  --inputs sql|arrow                           Default sql. Arrow requires --features arrow.
  --case ID                                    Exact case ID
  --ansi true|false                            Select one ANSI setting
  --stream-timeout-ms N                        Ordered JSON Lines with a per-case deadline\n  --baseline FILE                              Compare run with a saved JSON report
  --format text|json|html                      Default is text

The reference command runs the bundled PySpark adapter with uv and Java.
Omitting run keeps the original registered default. Program arguments pass through unchanged.")
}

fn parse_float_bound(arg: Option<OsString>) -> Result<f64, &'static str> {
    let invalid = "expected a number for --float-atol or --float-rtol";
    let raw = arg.as_ref().and_then(|s| s.to_str()).ok_or(invalid)?;
    let value = raw.parse::<f64>().map_err(|_| invalid)?;
    // A nonzero literal rounded to zero would silently select an exact baseline.
    let significand = raw.split_once(['e', 'E']).map_or(raw, |(s, _)| s);
    if value == 0.0 && significand.bytes().any(|b| matches!(b, b'1'..=b'9')) {
        return Err("float tolerance underflow: a nonzero value rounded to zero");
    }
    Ok(value)
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1).peekable();
    if args.next_if(|a| a == "--version" || a == "-V").is_some() {
        println!("spark-sql-conformance {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    if args.next_if(|arg| arg == "--python-helper").is_some() {
        if args.next().is_some() {
            return usage_error("--python-helper takes no arguments");
        }
        let source = include_bytes!("../adapters/spark_sql_conformance.py");
        return match io::stdout().write_all(source) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("could not write Python helper: {error}");
                ExitCode::from(2)
            }
        };
    }
    let reference = args.next_if(|a| a == "reference").is_some();
    let run_all = reference || args.next_if(|a| a == "run").is_some();
    let mut selection = OsString::from(if run_all { "all" } else { "registered" });
    let mut options = Options::default();
    let mut baseline_path = None;
    while let Some(arg) = args.peek() {
        if arg == "--" {
            args.next();
            break;
        } else if arg == "--suite" {
            args.next();
            selection = args.next().unwrap_or_default();
        } else if arg == "--spark-version" {
            args.next();
            let Some(raw) = args.next().and_then(|v| v.into_string().ok()) else {
                return usage_error("expected --spark-version VERSION");
            };
            options.version = match raw.parse() {
                Ok(version) => version,
                Err(error) => return usage_error(&format!("{error}")),
            };
        } else if arg == "--profile" {
            args.next();
            options.profile = match args.next().as_deref().and_then(|s| s.to_str()) {
                Some("data") => Profile::Data,
                Some("schema") => Profile::Schema,
                Some("full") => Profile::Full,
                _ => return usage_error("expected --profile data, schema or full"),
            };
        } else if arg == "--float-atol" || arg == "--float-rtol" {
            if reference {
                return usage_error("reference always compares floats exactly");
            }
            let absolute = arg == "--float-atol";
            args.next();
            let value = match parse_float_bound(args.next()) {
                Ok(value) => value,
                Err(message) => return usage_error(message),
            };
            let tolerance = if absolute {
                FloatTolerance::new(value, options.tolerance.relative())
            } else {
                FloatTolerance::new(options.tolerance.absolute(), value)
            };
            options.tolerance = match tolerance {
                Ok(tolerance) => tolerance,
                Err(e) => return usage_error(&e.to_string()),
            };
        } else if arg == "--inputs" {
            args.next();
            options.inputs = match args.next().as_deref().and_then(|s| s.to_str()) {
                Some("sql") => InputMode::Sql,
                Some("arrow") if reference => {
                    return usage_error("reference always uses SQL inputs");
                }
                #[cfg(feature = "arrow")]
                Some("arrow") => InputMode::Arrow,
                #[cfg(not(feature = "arrow"))]
                Some("arrow") => {
                    return usage_error("--inputs arrow requires building with --features arrow");
                }
                _ => return usage_error("expected --inputs sql or arrow"),
            };
        } else if arg == "--stream-timeout-ms" {
            if reference {
                return usage_error("reference requires the batch protocol");
            }
            args.next();
            let Some(ms) = args
                .next()
                .and_then(|v| v.into_string().ok())
                .and_then(|v| v.parse::<std::num::NonZeroU32>().ok())
            else {
                return usage_error(
                    "expected --stream-timeout-ms with a positive number of milliseconds",
                );
            };
            options.stream_timeout = Some(Duration::from_millis(ms.get().into()));
        } else if arg == "--baseline" {
            if reference {
                return usage_error(
                    "reference requires every case to pass and does not accept --baseline",
                );
            }
            args.next();
            let Some(path) = args.next() else {
                return usage_error("expected --baseline FILE");
            };
            baseline_path = Some(PathBuf::from(path));
        } else if arg == "--case" {
            args.next();
            let Some(id) = args
                .next()
                .and_then(|s| s.into_string().ok())
                .filter(|s| !s.is_empty())
            else {
                return usage_error("expected --case ID");
            };
            options.id = Some(id);
        } else if arg == "--ansi" {
            args.next();
            options.ansi = match args.next().as_deref().and_then(|s| s.to_str()) {
                Some("true") => Some(true),
                Some("false") => Some(false),
                _ => return usage_error("expected --ansi true or --ansi false"),
            };
        } else if arg == "--format" {
            args.next();
            match args.next().as_deref().and_then(|s| s.to_str()) {
                Some("text") => options.format = Format::Text,
                Some("json") => options.format = Format::Json,
                Some("html") => options.format = Format::Html,
                _ => return usage_error("expected --format text, json or html"),
            }
        } else if arg == "--help" || arg == "-h" {
            println!("{}", usage());
            return ExitCode::SUCCESS;
        } else if arg.as_encoded_bytes().starts_with(b"-") {
            return usage_error(&format!("unknown option {}", arg.to_string_lossy()));
        } else {
            break;
        }
    }
    let names: &[&str] = match selection.to_str() {
        Some("all") => &["registered", "documented", "apache", "regressions"],
        Some("registered") => &["registered"],
        Some("documented") => &["documented"],
        Some("apache") => &["apache"],
        Some("regressions") => &["regressions"],
        _ => return usage_error("unknown suite"),
    };
    let executor = if reference {
        if args.next().is_some() {
            return usage_error("reference does not take an executor command");
        }
        Executor::Reference
    } else {
        let Some(program) = args.next() else {
            return usage_error("missing executor command");
        };
        Executor::External {
            program,
            args: args.collect(),
        }
    };

    let json = options.format == Format::Json;
    #[cfg(unix)]
    if options.stream_timeout.is_some()
        && let Err(error) = stream::interrupt::install()
    {
        return run_error(
            &format!("cannot monitor stream cancellation: {error}"),
            json,
        );
    }
    let profile = options.profile;
    let baseline = match baseline_path
        .as_deref()
        .map(|path| {
            Baseline::load(
                path,
                profile,
                options.inputs,
                options.version,
                options.tolerance,
            )
        })
        .transpose()
    {
        Ok(baseline) => baseline,
        Err(error) => return run_error(&format!("invalid baseline: {error}"), json),
    };
    let mut reports = Vec::new();
    for &name in names {
        match run_suite(&executor, name, &options, baseline.as_ref()) {
            Ok(Some(report)) => reports.push(report),
            Ok(None) => continue,
            Err(error) => return run_error(&format!("{name}: {error}"), json),
        }
    }
    if reports.is_empty() {
        return run_error("no cases matched the selection", json);
    }
    let comparison = match baseline.as_ref().map(|b| b.compare(&reports)).transpose() {
        Ok(diff) => diff,
        Err(error) => return run_error(&error, json),
    };
    let mut run = match RunReport::from_suites(reports) {
        Ok(run) => run,
        Err(e) => return run_error(&e.to_string(), json),
    };
    if options.format != Format::Text {
        run.comparison = comparison.as_ref().map(|diff| json!(diff));
        if json {
            println!("{}", json!(run));
        } else {
            println!("{}", run.to_html());
        }
    } else {
        let changed = comparison.as_ref().map(|diff| diff.changed_cases());
        for suite in run.suites() {
            let messages: std::collections::HashMap<_, _> = suite
                .sql_diagnostics
                .iter()
                .filter(|d| d.message != d.condition)
                .map(|d| ((d.id.as_str(), d.ansi), &d.message))
                .collect();
            for failure in suite.report.failures() {
                let key = (suite.name.as_str(), failure.id.as_str(), failure.ansi);
                if matches!(
                    failure.kind,
                    FailureKind::RunnerError | FailureKind::EngineError | FailureKind::Timeout
                ) || changed.as_ref().is_none_or(|keys| keys.contains(&key))
                {
                    eprintln!("{}: {failure}", suite.name);
                    if let Some(message) = messages.get(&(failure.id.as_str(), failure.ansi)) {
                        eprintln!("  {message}");
                    }
                }
            }
        }
        run.print_summary();
        if let Some(diff) = &comparison {
            diff.print();
        }
    }
    let summary = run.summary();
    if comparison
        .as_ref()
        .map_or(summary.total == summary.passed, |diff| diff.passes(summary))
    {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn run_error(message: &str, json: bool) -> ExitCode {
    if json {
        println!(
            "{}",
            json!({"report_version":REPORT_VERSION, "error":message})
        );
    }
    eprintln!("{message}");
    ExitCode::from(2)
}

fn usage_error(message: &str) -> ExitCode {
    eprintln!("{message}\n{}", usage());
    ExitCode::from(2)
}

fn run_suite(
    executor: &Executor,
    name: &'static str,
    options: &Options,
    baseline: Option<&Baseline>,
) -> Result<Option<SuiteReport>, Box<dyn Error>> {
    let version = options.version;
    match name {
        "registered" => run(
            executor,
            name,
            version.registered_queries()?,
            options,
            baseline,
        ),
        "documented" => run(
            executor,
            name,
            version.documented_examples()?,
            options,
            baseline,
        ),
        "apache" => run(executor, name, version.apache_queries()?, options, baseline),
        "regressions" => run(
            executor,
            name,
            version.regression_queries()?,
            options,
            baseline,
        ),
        _ => Err("unknown suite".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use spark_sql_conformance::{
        apache_queries, documented_examples, registered_queries, regression_queries, suite_sha256,
    };

    fn request<T>(suite: &Suite<T>, name: &str) -> Value {
        InputMode::Sql.request(suite, name).unwrap()
    }

    #[test]
    fn reference_embeds_the_same_adapter_and_pins_the_requested_version() {
        for &version in SparkVersion::ALL {
            let command = Executor::Reference.command(version.as_str());
            let args: Vec<_> = command.get_args().collect();
            assert_eq!(command.get_program(), "uv");
            let package = format!("pyspark=={version}");
            assert!(args.iter().any(|a| *a == package.as_str()));
            assert!(
                args.last()
                    .is_some_and(|a| *a == include_str!("../adapters/run_pyspark.py"))
            );
        }
    }

    #[test]
    fn fingerprints_cover_answers_inputs_and_selection() -> serde_json::Result<()> {
        let mut suite = registered_queries()?;
        let full = suite_sha256(&suite, Profile::Full)?;
        assert_eq!(full.len(), 64);
        assert_eq!(full, suite_sha256(&registered_queries()?, Profile::Full)?);
        suite.cases.pop();
        let subset = suite_sha256(&suite, Profile::Full)?;
        assert_ne!(full, subset);
        let input = request(&suite, "registered");
        suite.cases[0].unordered = true;
        assert_ne!(subset, suite_sha256(&suite, Profile::Full)?);
        assert_eq!(input, request(&suite, "registered"));
        suite.cases[0].unordered = false;
        suite.cases[0].expected.rows.clear();
        assert_ne!(subset, suite_sha256(&suite, Profile::Full)?);
        assert_eq!(input, request(&suite, "registered"));
        let changed = suite_sha256(&suite, Profile::Full)?;
        suite.tables.clear();
        assert_ne!(changed, suite_sha256(&suite, Profile::Full)?);
        Ok(())
    }

    #[test]
    fn send_inputs_without_reference_answers() -> serde_json::Result<()> {
        fn assert_inputs<T>(suite: &Suite<T>, name: &str) {
            let batch = request(suite, name);
            assert_eq!(batch["tables"], json!(suite.tables));
            assert_eq!(
                batch["cases"].as_array().map(Vec::len),
                Some(suite.cases.len())
            );
            for (i, case) in suite.cases.iter().enumerate() {
                let mut entry = json!({"id":case.id, "ansi":case.ansi, "sql":case.sql});
                if !case.views.is_empty() {
                    entry["views"] = json!(case.views);
                }
                assert_eq!(batch["cases"][i], entry);
            }
        }
        assert_inputs(&registered_queries()?, "registered");
        assert_inputs(&documented_examples()?, "documented");
        assert_inputs(&apache_queries()?, "apache");
        assert_inputs(&regression_queries()?, "regressions");
        Ok(())
    }
}
