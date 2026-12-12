//! Run an external SQL engine with one JSON batch on stdin and one on stdout.
//! Only the checker reads the reference results. See adapters/run_pyspark.py.

use std::collections::BTreeMap;
use std::error::Error;
use std::io::Write;
use std::process::{Command, ExitCode, Stdio};

use serde::Deserialize;
use serde_json::{Value, json};
use spark_sql_conformance::{QueryResult, Suite, registered_queries};

fn request(suite: &Suite) -> Value {
    let cases: Vec<_> = suite
        .cases
        .iter()
        .map(|c| json!({"id": c.id, "ansi": c.ansi, "sql": c.sql}))
        .collect();
    json!({
        "spark_version": suite.spark_version,
        "timezone": suite.timezone,
        "tables": suite.tables,
        "cases": cases,
    })
}

#[derive(Deserialize)]
struct Observation {
    id: String,
    ansi: bool,
    #[serde(flatten)]
    outcome: Outcome,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Outcome {
    Success { result: QueryResult },
    Failure { error: String },
}

fn check(suite: &Suite, observations: &[Observation]) -> Result<usize, String> {
    let mut results = BTreeMap::new();
    for obs in observations {
        let key = (obs.id.as_str(), obs.ansi);
        if results.insert(key, &obs.outcome).is_some() {
            return Err(format!("duplicate result for {} ANSI={}", obs.id, obs.ansi));
        }
    }
    let mut passed = 0;
    for case in &suite.cases {
        let label = format!("{} ANSI={}", case.id, case.ansi);
        match results.remove(&(case.id.as_str(), case.ansi)) {
            None => eprintln!("{label}: missing result"),
            Some(Outcome::Failure { error }) => eprintln!("{label}: {error}"),
            Some(Outcome::Success { result }) if result == &case.expected => passed += 1,
            Some(Outcome::Success { result }) => {
                eprintln!("{label}: expected {:?}, got {result:?}", case.expected);
            }
        }
    }
    if let Some((id, ansi)) = results.keys().next() {
        return Err(format!("unexpected result for {id} ANSI={ansi}"));
    }
    Ok(passed)
}

fn run(mut command: Command, suite: &Suite) -> Result<Vec<Observation>, Box<dyn Error>> {
    let input = serde_json::to_vec(&request(suite))?;
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().ok_or("missing adapter stdin")?;
    // Drain stdout while sending the batch, even if both exceed the pipe buffers.
    let writer = std::thread::spawn(move || stdin.write_all(&input));
    let output = child.wait_with_output()?;
    let sent = writer.join().map_err(|_| "adapter input thread failed")?;
    if !output.status.success() {
        return Err(format!("adapter exited with {}", output.status).into());
    }
    sent?;
    Ok(serde_json::from_slice(&output.stdout)?)
}

fn main() -> Result<ExitCode, Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let program = args
        .next()
        .ok_or("usage: spark-sql-conformance PROGRAM [ARGS...]")?;
    let mut command = Command::new(program);
    command.args(args);
    let suite = registered_queries()?;
    let passed = check(&suite, &run(command, &suite)?)?;
    let total = suite.cases.len();
    println!(
        "{passed}/{total} passed against Spark {}",
        suite.spark_version
    );
    Ok(if passed == total {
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
        let suite = registered_queries()?;
        let batch = request(&suite);
        assert_eq!(batch["tables"], json!(suite.tables));
        for (i, case) in suite.cases.iter().enumerate() {
            assert_eq!(
                batch["cases"][i],
                json!({"id":case.id, "ansi":case.ansi, "sql":case.sql})
            );
        }
        Ok(())
    }

    #[test]
    fn require_one_exact_answer_per_query_and_ansi_mode() -> Result<(), Box<dyn Error>> {
        let mut suite = registered_queries()?;
        suite.cases.retain(|case| case.id == "empty_rollup");
        let answer = |ansi| {
            json!({
                "id": "empty_rollup", "ansi": ansi,
                "result": {
                    "schema": [{"name":"n","type":"long"}, {"name":"total","type":"long"}],
                    "rows": [["0",null]]
                }
            })
        };
        let compare = |entries: Value| -> Result<usize, Box<dyn Error>> {
            let observations: Vec<Observation> = serde_json::from_value(entries)?;
            Ok(check(&suite, &observations)?)
        };
        let mut entries = json!([answer(true), answer(false)]);
        assert_eq!(compare(entries.clone())?, 2);
        assert_eq!(compare(json!([answer(false)]))?, 1);
        assert!(compare(json!([answer(false), answer(false)])).is_err());
        entries[0]["result"]["rows"][0][1] = json!("NULL");
        assert_eq!(compare(entries.clone())?, 1);
        entries[0] = json!({"id":"empty_rollup","ansi":true,"error":"UNSUPPORTED"});
        assert_eq!(compare(entries.clone())?, 1);
        entries[0]["id"] = json!("unknown");
        assert!(compare(entries).is_err());
        let mut invalid = answer(true);
        invalid["error"] = json!("also failed");
        assert!(compare(json!([invalid, answer(false)])).is_err());
        Ok(())
    }
}
