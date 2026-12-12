//! Run queries in a caller-owned session or check observations from an external process.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Case, FailureKind, QueryResult, Report, Suite, TypedRows};

/// The only per-query input exposed to an executor.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Query<'a> {
    pub id: &'a str,
    pub ansi: bool,
    pub sql: &'a str,
}

impl<T> Case<T> {
    /// Borrow the execution inputs without the expected answer.
    pub fn query(&self) -> Query<'_> {
        Query {
            id: &self.id,
            ansi: self.ansi,
            sql: &self.sql,
        }
    }
}

/// An observation for one case. Only a matching result or Spark error can pass.
/// Use the last two variants to record a problem and continue running the suite.
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Outcome<T> {
    Success {
        result: T,
    },
    Failure {
        error: String,
        #[serde(default)]
        types: Vec<Value>,
    },
    Unsupported {
        #[serde(rename = "unsupported")]
        reason: String,
    },
    RunnerError {
        #[serde(rename = "runner_error")]
        reason: String,
    },
}

/// One response in an external batch. The runner records its own times for
/// in-process queries.
#[derive(Debug, Deserialize, Serialize)]
pub struct Observation<T> {
    pub id: String,
    pub ansi: bool,
    /// Actual query start and end in microseconds since the Unix epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_us: Option<[u64; 2]>,
    #[serde(flatten)]
    pub outcome: Outcome<T>,
}

/// The reference format determines the comparison rules and result type.
/// Callers supply query results. They do not implement this trait.
pub trait Expectation: Debug + Sized {
    type Output: Debug;

    fn agrees(
        case: &Case<Self>,
        actual: &Outcome<Self::Output>,
        window_us: Option<[u64; 2]>,
    ) -> bool;

    /// Classify a difference after the suite's comparison rules have run.
    fn mismatch_kind(&self, actual: &Outcome<Self::Output>) -> FailureKind {
        match actual {
            Outcome::Success { .. } => FailureKind::ValueMismatch,
            _ => FailureKind::ErrorMismatch,
        }
    }
}

fn mismatch<T>(
    expected: &Outcome<T>,
    actual: &Outcome<T>,
    same_type: impl FnOnce(&T, &T) -> bool,
) -> FailureKind {
    use Outcome::*;
    match (expected, actual) {
        (Success { result: a }, Success { result: b }) if same_type(a, b) => {
            FailureKind::ValueMismatch
        }
        (Success { .. }, Success { .. }) => FailureKind::TypeMismatch,
        (Failure { error: a, .. }, Failure { error: b, .. }) if a == b => FailureKind::TypeMismatch,
        _ => FailureKind::ErrorMismatch,
    }
}

impl Expectation for QueryResult {
    type Output = QueryResult;

    fn agrees(case: &Case<Self>, actual: &Outcome<QueryResult>, _: Option<[u64; 2]>) -> bool {
        matches!(actual, Outcome::Success { result } if *result == case.expected)
    }

    fn mismatch_kind(&self, actual: &Outcome<QueryResult>) -> FailureKind {
        match actual {
            Outcome::Success { result } if result.schema != self.schema => {
                FailureKind::TypeMismatch
            }
            Outcome::Success { .. } => FailureKind::ValueMismatch,
            _ => FailureKind::ErrorMismatch,
        }
    }
}

impl Expectation for Outcome<QueryResult> {
    type Output = QueryResult;

    fn agrees(case: &Case<Self>, actual: &Self, _: Option<[u64; 2]>) -> bool {
        *actual == case.expected
    }

    fn mismatch_kind(&self, actual: &Self) -> FailureKind {
        mismatch(self, actual, |a, b| a.schema == b.schema)
    }
}

impl Expectation for Outcome<TypedRows> {
    type Output = TypedRows;

    fn agrees(case: &Case<Self>, actual: &Self, window_us: Option<[u64; 2]>) -> bool {
        case.matches(actual, window_us)
    }

    fn mismatch_kind(&self, actual: &Self) -> FailureKind {
        mismatch(self, actual, |a, b| a.types == b.types)
    }
}

fn micros(t: SystemTime) -> Option<u64> {
    t.duration_since(UNIX_EPOCH)
        .ok()?
        .as_micros()
        .try_into()
        .ok()
}

fn query_window(start: SystemTime) -> Option<[u64; 2]> {
    Some([micros(start)?, micros(SystemTime::now())?])
}

impl<E: Expectation> Suite<E> {
    fn report(&self) -> Report {
        Report::new(self.cases.len())
    }

    /// Run each case once, in order. Set up the session time zone and input
    /// tables before calling. Apply the query's ANSI setting before execution.
    /// Return SQL errors as `Ok(Outcome::Failure { .. })` so comparison can
    /// continue. Use [Outcome::Unsupported] for missing engine features and
    /// [Outcome::RunnerError] for a recoverable execution or conversion issue.
    /// An outer `Err` stops the run and preserves the caller's error.
    pub fn run<Err>(
        &self,
        mut execute: impl FnMut(Query<'_>) -> Result<Outcome<E::Output>, Err>,
    ) -> Result<Report, Err> {
        let mut report = self.report();
        for case in &self.cases {
            let start = SystemTime::now();
            let outcome = execute(case.query())?;
            report.record(case, Some(&outcome), query_window(start));
        }
        Ok(report)
    }

    /// Like [Self::run], with a callback that can borrow a mutable session
    /// across an await. The caller supplies the async runtime.
    pub async fn run_async<Err>(
        &self,
        mut execute: impl AsyncFnMut(Query<'_>) -> Result<Outcome<E::Output>, Err>,
    ) -> Result<Report, Err> {
        let mut report = self.report();
        for case in &self.cases {
            let start = SystemTime::now();
            let outcome = execute(case.query()).await?;
            report.record(case, Some(&outcome), query_window(start));
        }
        Ok(report)
    }

    /// Check an unordered batch from an external executor. The batch times
    /// bound any query timestamps reported by that executor.
    pub fn check_batch(
        &self,
        observations: &[Observation<E::Output>],
        start: SystemTime,
        end: SystemTime,
    ) -> Result<Report, String> {
        let bounds = micros(start).zip(micros(end));
        let mut results = BTreeMap::new();
        for obs in observations {
            if let Some([lo, hi]) = obs.window_us
                && !bounds.is_some_and(|(s, e)| s <= lo && lo <= hi && hi <= e)
            {
                return Err(format!(
                    "{} ANSI={}: invalid query window",
                    obs.id, obs.ansi
                ));
            }
            if results.insert((obs.id.as_str(), obs.ansi), obs).is_some() {
                return Err(format!("duplicate result for {} ANSI={}", obs.id, obs.ansi));
            }
        }
        let mut report = self.report();
        for case in &self.cases {
            let obs = results.remove(&(case.id.as_str(), case.ansi));
            report.record(case, obs.map(|o| &o.outcome), obs.and_then(|o| o.window_us));
        }
        if let Some((id, ansi)) = results.keys().next() {
            return Err(format!("unexpected result for {id} ANSI={ansi}"));
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registered_queries;
    use serde_json::json;
    use std::error::Error;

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
            Ok(suite
                .check_batch(&observations, UNIX_EPOCH, SystemTime::now())?
                .passed())
        };
        let mut entries = json!([answer(true), answer(false)]);
        assert_eq!(compare(entries.clone())?, 2);
        let mut bad_time = entries.clone();
        bad_time[0]["window_us"] = json!([9, 8]);
        assert!(compare(bad_time).is_err());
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
