//! Run queries in a caller-owned session or check observations from an external process.

use std::collections::BTreeMap;
use std::fmt::{self, Debug};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Case, QueryResult, Suite, TypedRows};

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

/// A successful result or a Spark error condition. Some execution errors
/// occur after Spark has already reported the output types.
#[derive(Debug, Deserialize, PartialEq, Eq)]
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
}

/// One response in an external batch. The runner records its own times for
/// in-process queries.
#[derive(Debug, Deserialize)]
pub struct Observation<T> {
    pub id: String,
    pub ansi: bool,
    /// Actual query start and end in microseconds since the Unix epoch.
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
}

impl Expectation for QueryResult {
    type Output = QueryResult;

    fn agrees(case: &Case<Self>, actual: &Outcome<QueryResult>, _: Option<[u64; 2]>) -> bool {
        matches!(actual, Outcome::Success { result } if *result == case.expected)
    }
}

impl Expectation for Outcome<QueryResult> {
    type Output = QueryResult;

    fn agrees(case: &Case<Self>, actual: &Self, _: Option<[u64; 2]>) -> bool {
        *actual == case.expected
    }
}

impl Expectation for Outcome<TypedRows> {
    type Output = TypedRows;

    fn agrees(case: &Case<Self>, actual: &Self, window_us: Option<[u64; 2]>) -> bool {
        case.matches(actual, window_us)
    }
}

/// A missing or incorrect answer, identified in the same way as the query.
#[derive(Debug, PartialEq, Eq)]
pub struct Failure {
    pub id: String,
    pub ansi: bool,
    pub reason: String,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ANSI={}: {}", self.id, self.ansi, self.reason)
    }
}

/// A completed run. Failures appear in suite order, regardless of reply order.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub struct Report {
    total: usize,
    failures: Vec<Failure>,
}

impl Report {
    pub fn total(&self) -> usize {
        self.total
    }

    pub fn passed(&self) -> usize {
        self.total - self.failures.len()
    }

    pub fn is_success(&self) -> bool {
        self.failures.is_empty()
    }

    pub fn failures(&self) -> &[Failure] {
        &self.failures
    }

    fn record<E: Expectation>(
        &mut self,
        case: &Case<E>,
        actual: Option<&Outcome<E::Output>>,
        window_us: Option<[u64; 2]>,
    ) {
        let reason = match actual {
            None => "missing result".to_owned(),
            Some(outcome) if E::agrees(case, outcome, window_us) => return,
            Some(outcome) => format!("expected {:?}, got {outcome:?}", case.expected),
        };
        self.failures.push(Failure {
            id: case.id.clone(),
            ansi: case.ansi,
            reason,
        });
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
        Report {
            total: self.cases.len(),
            failures: Vec::new(),
        }
    }

    /// Run each case once, in order. Set up the session time zone and input
    /// tables before calling. Apply the query's ANSI setting before execution.
    /// Return SQL errors as `Ok(Outcome::Failure { .. })` so comparison can
    /// continue. An outer `Err` stops the run and preserves the caller's error.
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
