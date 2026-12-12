//! Run an external SQL engine with one JSON batch on stdin and one on stdout.
//! Only the checker reads the reference results. See adapters/run_pyspark.py.

mod baseline;
mod coverage;

use std::error::Error;
use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, ExitCode, Stdio};
use std::time::SystemTime;

use baseline::Baseline;
use coverage::Coverage;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use spark_sql_conformance::{
    Case, Expectation, FailureKind, Observation, Report, Suite, Summary, apache_queries,
    documented_examples, registered_queries,
};

fn request<T>(suite: &Suite<T>, name: &str) -> Value {
    let cases: Vec<_> = suite.cases.iter().map(Case::query).collect();
    let mut batch = json!({
        "spark_version": suite.spark_version,
        "timezone": suite.timezone,
        "tables": suite.tables,
        "cases": cases,
    });
    if name != "registered" {
        batch["suite"] = json!(name);
    }
    batch
}

// Compute this separately from the executor request. Expected answers must
// affect baseline identity without being sent to the engine.
fn suite_sha256<T: Serialize>(suite: &Suite<T>) -> serde_json::Result<String> {
    let cases = suite
        .cases
        .iter()
        .map(|case| (case.query(), &case.expected))
        .collect::<Vec<_>>();
    let mut data =
        serde_json::to_value((&suite.spark_version, &suite.timezone, &suite.tables, cases))?;
    data.sort_all_objects();
    let digest = Sha256::digest(serde_json::to_vec(&data)?);
    Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[derive(Deserialize, Serialize)]
struct SuiteReport {
    name: String,
    spark_version: String,
    suite_sha256: String,
    #[serde(skip_deserializing)]
    coverage: Coverage,
    #[serde(flatten)]
    report: Report,
}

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

#[derive(Default)]
struct Filter {
    id: Option<String>,
    ansi: Option<bool>,
}

impl Filter {
    fn includes<T>(&self, case: &Case<T>) -> bool {
        self.id.as_ref().is_none_or(|id| id == &case.id)
            && self.ansi.is_none_or(|ansi| ansi == case.ansi)
    }
}

fn run<E: Expectation + Serialize>(
    executor: &Executor,
    name: &'static str,
    mut suite: Suite<E>,
    filter: &Filter,
    baseline: Option<&Baseline>,
) -> Result<Option<SuiteReport>, Box<dyn Error>>
where
    E::Output: DeserializeOwned,
{
    suite.cases.retain(|case| filter.includes(case));
    if suite.cases.is_empty() {
        return Ok(None);
    }
    let suite_sha256 = suite_sha256(&suite)?;
    if let Some(previous) = baseline {
        previous.check(name, &suite, &suite_sha256)?;
    }
    let input = serde_json::to_vec(&request(&suite, name))?;
    let mut command = executor.command(&suite.spark_version);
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
    let observations: Vec<Observation<E::Output>> = serde_json::from_slice(&output.stdout)?;
    let report = suite.check_batch(&observations, start, end)?;
    Ok(Some(SuiteReport {
        coverage: Coverage::for_suite(&suite, &report),
        name: name.into(),
        spark_version: suite.spark_version,
        suite_sha256,
        report,
    }))
}

const USAGE: &str = "usage: spark-sql-conformance reference [OPTIONS]
       spark-sql-conformance run [OPTIONS] -- PROGRAM [ARGS...]
       spark-sql-conformance [OPTIONS] PROGRAM [ARGS...]

  --suite registered|documented|apache|all    Both commands default to all
  --case ID                                    Exact case ID
  --ansi true|false                            Select one ANSI setting
  --baseline FILE                              Compare run with a saved JSON report
  --format text|json                           Default is text

The reference command runs the bundled PySpark adapter with uv and Java.
Omitting run keeps the original registered default. Program arguments pass through unchanged.";

const REPORT_VERSION: u32 = 1;

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1).peekable();
    if args.next_if(|a| a == "--version" || a == "-V").is_some() {
        println!("spark-sql-conformance {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let reference = args.next_if(|a| a == "reference").is_some();
    let run_all = reference || args.next_if(|a| a == "run").is_some();
    let mut selection = OsString::from(if run_all { "all" } else { "registered" });
    let mut filter = Filter::default();
    let mut baseline_path = None;
    let mut json = false;
    while let Some(arg) = args.peek() {
        if arg == "--" {
            args.next();
            break;
        } else if arg == "--suite" {
            args.next();
            selection = args.next().unwrap_or_default();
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
            filter.id = Some(id);
        } else if arg == "--ansi" {
            args.next();
            filter.ansi = match args.next().as_deref().and_then(|s| s.to_str()) {
                Some("true") => Some(true),
                Some("false") => Some(false),
                _ => return usage_error("expected --ansi true or --ansi false"),
            };
        } else if arg == "--format" {
            args.next();
            match args.next().as_deref().and_then(|s| s.to_str()) {
                Some("text") => json = false,
                Some("json") => json = true,
                _ => return usage_error("expected --format text or --format json"),
            }
        } else if arg == "--help" || arg == "-h" {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        } else if arg.as_encoded_bytes().starts_with(b"-") {
            return usage_error(&format!("unknown option {}", arg.to_string_lossy()));
        } else {
            break;
        }
    }
    let names: &[&str] = match selection.to_str() {
        Some("all") => &["registered", "documented", "apache"],
        Some("registered") => &["registered"],
        Some("documented") => &["documented"],
        Some("apache") => &["apache"],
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

    let baseline = match baseline_path.as_deref().map(Baseline::load).transpose() {
        Ok(baseline) => baseline,
        Err(error) => return run_error(&format!("invalid baseline: {error}"), json),
    };
    let mut reports = Vec::new();
    for &name in names {
        match run_suite(&executor, name, &filter, baseline.as_ref()) {
            Ok(Some(report)) => reports.push(report),
            Ok(None) => continue,
            Err(error) => return run_error(&format!("{name}: {error}"), json),
        }
    }
    if reports.is_empty() {
        return run_error("no cases matched the selection", json);
    }
    let coverage = Coverage::combine(&reports);
    let summary = Summary::from_reports(reports.iter().map(|s| &s.report));
    let comparison = match baseline.as_ref().map(|b| b.compare(&reports)).transpose() {
        Ok(diff) => diff,
        Err(error) => return run_error(&error, json),
    };
    if json {
        let mut output = json!({"report_version":REPORT_VERSION, "summary":summary, "coverage":coverage, "suites":reports});
        if let Some(diff) = &comparison {
            output["comparison"] = json!(diff);
        }
        println!("{output}");
    } else {
        let changed = comparison.as_ref().map(|diff| diff.changed_cases());
        for suite in &reports {
            for failure in suite.report.failures() {
                let key = (suite.name.as_str(), failure.id.as_str(), failure.ansi);
                if failure.kind == FailureKind::RunnerError
                    || changed.as_ref().is_none_or(|keys| keys.contains(&key))
                {
                    eprintln!("{}: {failure}", suite.name);
                }
            }
            println!(
                "{}: {}/{} passed against Spark {}",
                suite.name,
                suite.report.passed(),
                suite.report.total(),
                suite.spark_version
            );
        }
        if let Some(percent) = summary.compatibility_percent {
            println!(
                "Compatibility: {}/{} ({percent:.2}%)",
                summary.passed, summary.total
            );
        }
        coverage.print();
        if summary.passed != summary.total {
            println!(
                "Value mismatch: {}  Type mismatch: {}  Error mismatch: {}  Unsupported: {}  Runner error: {}",
                summary.value_mismatch,
                summary.type_mismatch,
                summary.error_mismatch,
                summary.unsupported,
                summary.runner_error
            );
        }
        if let Some(diff) = &comparison {
            diff.print();
        }
    }
    if comparison
        .as_ref()
        .map_or(summary.total == summary.passed, |diff| {
            diff.passes(&summary)
        })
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
    eprintln!("{message}\n{USAGE}");
    ExitCode::from(2)
}

fn run_suite(
    executor: &Executor,
    name: &'static str,
    filter: &Filter,
    baseline: Option<&Baseline>,
) -> Result<Option<SuiteReport>, Box<dyn Error>> {
    match name {
        "registered" => run(executor, name, registered_queries()?, filter, baseline),
        "documented" => run(executor, name, documented_examples()?, filter, baseline),
        "apache" => run(executor, name, apache_queries()?, filter, baseline),
        _ => Err("unknown suite".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_embeds_the_same_adapter_and_pins_the_requested_version() {
        let command = Executor::Reference.command("4.2.0");
        let args: Vec<_> = command.get_args().collect();
        assert_eq!(command.get_program(), "uv");
        assert!(args.iter().any(|a| *a == "pyspark==4.2.0"));
        assert!(
            args.last()
                .is_some_and(|a| *a == include_str!("../adapters/run_pyspark.py"))
        );
    }

    #[test]
    fn fingerprints_cover_answers_inputs_and_selection() -> serde_json::Result<()> {
        let mut suite = registered_queries()?;
        let full = suite_sha256(&suite)?;
        assert_eq!(full.len(), 64);
        assert_eq!(full, suite_sha256(&registered_queries()?)?);
        suite.cases.pop();
        let subset = suite_sha256(&suite)?;
        assert_ne!(full, subset);
        let input = request(&suite, "registered");
        suite.cases[0].expected.rows.clear();
        assert_ne!(subset, suite_sha256(&suite)?);
        assert_eq!(input, request(&suite, "registered"));
        let changed = suite_sha256(&suite)?;
        suite.tables.clear();
        assert_ne!(changed, suite_sha256(&suite)?);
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
                assert_eq!(
                    batch["cases"][i],
                    json!({"id":case.id, "ansi":case.ansi, "sql":case.sql})
                );
            }
        }
        assert_inputs(&registered_queries()?, "registered");
        assert_inputs(&documented_examples()?, "documented");
        assert_inputs(&apache_queries()?, "apache");
        Ok(())
    }
}
