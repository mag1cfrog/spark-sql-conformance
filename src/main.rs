//! Run an external SQL engine with one JSON batch on stdin and one on stdout.
//! Only the checker reads the reference results. See adapters/run_pyspark.py.

use std::error::Error;
use std::io::Write;
use std::process::{Command, ExitCode, Stdio};
use std::time::SystemTime;

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use spark_sql_conformance::{
    Case, Expectation, Observation, Suite, apache_queries, documented_examples, registered_queries,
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

fn run<E: Expectation>(
    command: &mut Command,
    name: &str,
    suite: Suite<E>,
) -> Result<bool, Box<dyn Error>>
where
    E::Output: DeserializeOwned,
{
    let input = serde_json::to_vec(&request(&suite, name))?;
    let start = SystemTime::now();
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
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
    for failure in report.failures() {
        eprintln!("{failure}");
    }
    println!(
        "{name}: {}/{} passed against Spark {}",
        report.passed(),
        report.total(),
        suite.spark_version
    );
    Ok(report.is_success())
}

fn main() -> Result<ExitCode, Box<dyn Error>> {
    const USAGE: &str =
        "usage: spark-sql-conformance [--suite registered|documented|apache|all] PROGRAM [ARGS...]";
    let mut args = std::env::args_os().skip(1).peekable();
    if args.next_if(|a| a == "--help" || a == "-h").is_some() {
        println!("{USAGE}");
        println!("The default suite is registered. To run all suites on PySpark, use");
        println!("  spark-sql-conformance --suite all uv run --script adapters/run_pyspark.py");
        return Ok(ExitCode::SUCCESS);
    }
    let selection = if args.next_if(|a| a == "--suite").is_some() {
        args.next().ok_or(USAGE)?
    } else {
        "registered".into()
    };
    let selected = selection.to_str().ok_or(USAGE)?;
    let suites: &[&str] = if selected == "all" {
        &["registered", "documented", "apache"]
    } else {
        std::slice::from_ref(&selected)
    };
    let mut command = Command::new(args.next().ok_or(USAGE)?);
    command.args(args);
    let mut passed = true;
    for &name in suites {
        passed &= match name {
            "registered" => run(&mut command, name, registered_queries()?)?,
            "documented" => run(&mut command, name, documented_examples()?)?,
            "apache" => run(&mut command, name, apache_queries()?)?,
            _ => return Err(USAGE.into()),
        };
    }
    Ok(if passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
