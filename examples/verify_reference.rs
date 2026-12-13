//! Score candidate files with the library before they are bundled.
//! The reference maintenance script supplies the directory and PySpark command.

use std::{
    env,
    error::Error,
    ffi::OsString,
    fs,
    path::Path,
    process::{Command, Stdio},
    time::SystemTime,
};

use serde::{Serialize, de::DeserializeOwned};
use spark_sql_conformance::{
    Expectation, InputMode, Observation, Outcome, Profile, QueryResult, RunReport, Suite,
    SuiteReport, TypedRows,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn check<T>(dir: &Path, name: &str, filename: &str, adapter: &[OsString]) -> Result<SuiteReport>
where
    T: Expectation + DeserializeOwned + Serialize,
    T::Output: DeserializeOwned + Serialize,
{
    let suite: Suite<T> = serde_json::from_slice(&fs::read(dir.join(filename))?)?;
    let request = InputMode::Sql.request(&suite, name)?;
    let start = SystemTime::now();
    let (program, args) = adapter.split_first().ok_or("missing PySpark command")?;
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    // The reference adapter reads the entire request before writing its batch.
    let sent = serde_json::to_writer(child.stdin.take().ok_or("missing stdin")?, &request);
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(format!("{name}: PySpark exited with {}", output.status).into());
    }
    sent?;
    let observations: Vec<Observation<T::Output>> = serde_json::from_slice(&output.stdout)?;
    Ok(SuiteReport::check_summary(
        name,
        suite,
        Profile::Full,
        InputMode::Sql,
        &observations,
        start..=SystemTime::now(),
    )?)
}

fn main() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let directory = args.next().ok_or("expected a reference directory")?;
    let dir = Path::new(&directory);
    let adapter: Vec<_> = args.collect();
    let report = RunReport::from_suites(vec![
        check::<QueryResult>(dir, "registered", "registered-queries.json", &adapter)?,
        check::<Outcome<TypedRows>>(dir, "documented", "documented.json", &adapter)?,
        check::<Outcome<QueryResult>>(dir, "apache", "apache.json", &adapter)?,
        check::<Outcome<QueryResult>>(dir, "regressions", "regressions.json", &adapter)?,
    ])?;
    println!("{}", serde_json::to_string(&report)?);
    if !report.is_success() {
        return Err("candidate differs from PySpark".into());
    }
    Ok(())
}
