//! Run an external SQL engine with one JSON batch on stdin and one on stdout.
//! Only the checker reads the reference results. See adapters/run_pyspark.py.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::Debug;
use std::io::Write;
use std::process::{Command, ExitCode, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use spark_sql_conformance::{
    Case, Outcome, QueryResult, Suite, TypedRows, apache_queries, documented_examples,
    registered_queries,
};

fn request<T>(suite: &Suite<T>, name: &str) -> Value {
    let cases: Vec<_> = suite
        .cases
        .iter()
        .map(|c| json!({"id": c.id, "ansi": c.ansi, "sql": c.sql}))
        .collect();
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

#[derive(Deserialize)]
struct Observation<T> {
    id: String,
    ansi: bool,
    window_us: Option<[u64; 2]>,
    #[serde(flatten)]
    outcome: Outcome<T>,
}

fn registered_matches(case: &Case, obs: &Observation<QueryResult>) -> bool {
    matches!(&obs.outcome, Outcome::Success { result } if *result == case.expected)
}

fn check<E: Debug, T: Debug>(
    suite: &Suite<E>,
    observations: &[Observation<T>],
    agrees: impl Fn(&Case<E>, &Observation<T>) -> bool,
) -> Result<usize, String> {
    let mut results = BTreeMap::new();
    for obs in observations {
        let key = (obs.id.as_str(), obs.ansi);
        if results.insert(key, obs).is_some() {
            return Err(format!("duplicate result for {} ANSI={}", obs.id, obs.ansi));
        }
    }
    let mut passed = 0;
    for case in &suite.cases {
        let label = format!("{} ANSI={}", case.id, case.ansi);
        match results.remove(&(case.id.as_str(), case.ansi)) {
            None => eprintln!("{label}: missing result"),
            Some(obs) if agrees(case, obs) => passed += 1,
            Some(obs) => eprintln!(
                "{label}: expected {:?}, got {:?}",
                case.expected, obs.outcome
            ),
        }
    }
    if let Some((id, ansi)) = results.keys().next() {
        return Err(format!("unexpected result for {id} ANSI={ansi}"));
    }
    Ok(passed)
}

fn run<E: Debug, T: Debug + DeserializeOwned>(
    command: &mut Command,
    name: &str,
    suite: Suite<E>,
    agrees: impl Fn(&Case<E>, &Observation<T>) -> bool,
) -> Result<bool, Box<dyn Error>> {
    let input = serde_json::to_vec(&request(&suite, name))?;
    let start = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().ok_or("missing adapter stdin")?;
    // Drain stdout while sending the batch, even if both exceed the pipe buffers.
    let writer = std::thread::spawn(move || stdin.write_all(&input));
    let output = child.wait_with_output()?;
    let end = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
    let sent = writer.join().map_err(|_| "adapter input thread failed")?;
    if !output.status.success() {
        return Err(format!("adapter exited with {}", output.status).into());
    }
    sent?;
    let observations: Vec<Observation<T>> = serde_json::from_slice(&output.stdout)?;
    for obs in &observations {
        if let Some([lo, hi]) = obs.window_us
            && (u128::from(lo) < start || lo > hi || u128::from(hi) > end)
        {
            return Err(format!("{} ANSI={}: invalid query window", obs.id, obs.ansi).into());
        }
    }
    let passed = check(&suite, &observations, agrees)?;
    let total = suite.cases.len();
    println!(
        "{name}: {passed}/{total} passed against Spark {}",
        suite.spark_version
    );
    Ok(passed == total)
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
            "registered" => run(
                &mut command,
                name,
                registered_queries()?,
                registered_matches,
            )?,
            "documented" => run(
                &mut command,
                name,
                documented_examples()?,
                |case, obs: &Observation<TypedRows>| case.matches(&obs.outcome, obs.window_us),
            )?,
            "apache" => run(
                &mut command,
                name,
                apache_queries()?,
                |case, obs: &Observation<QueryResult>| case.expected == obs.outcome,
            )?,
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
            let observations: Vec<Observation<QueryResult>> = serde_json::from_value(entries)?;
            Ok(check(&suite, &observations, registered_matches)?)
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
