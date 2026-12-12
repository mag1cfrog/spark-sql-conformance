//! Run queries in a caller-owned session or check observations from an external process.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Case, Expectation, Profile, Report, Suite, View};

/// The only per-query input exposed to an executor.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Query<'a> {
    pub id: &'a str,
    pub ansi: bool,
    pub sql: &'a str,
    /// Install in order. Replace the previous set whenever this slice changes,
    /// including when it becomes empty. Identical sets may share a session.
    #[serde(skip_serializing_if = "<[View]>::is_empty")]
    pub views: &'a [View],
}

impl<T> Case<T> {
    /// Borrow the execution inputs without the expected answer.
    pub fn query(&self) -> Query<'_> {
        Query {
            id: &self.id,
            ansi: self.ansi,
            sql: &self.sql,
            views: &self.views,
        }
    }
}

/// An observation for one case. Only a matching result or Spark error can pass.
/// Input and execution failures never satisfy an expected SQL error.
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
    /// The engine rejected an input view or Arrow table.
    InputError {
        #[serde(rename = "input_error")]
        reason: String,
    },
    /// The engine crashed or failed outside normal SQL error handling.
    EngineError {
        #[serde(rename = "engine_error")]
        reason: String,
    },
    /// The query exceeded its execution budget.
    Timeout {
        #[serde(rename = "timeout")]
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

pub(crate) fn micros(t: SystemTime) -> Option<u64> {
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
    /// Select a comparison profile without modifying the original suite.
    pub fn with_profile(&self, profile: Profile) -> ProfiledSuite<'_, E> {
        ProfiledSuite {
            suite: self,
            profile,
        }
    }

    /// Run each case once, in order. Set up the session time zone and input
    /// tables before calling. Apply the query's ANSI setting before execution.
    /// Return SQL errors as `Ok(Outcome::Failure { .. })` so comparison can
    /// continue. Use [Outcome::Unsupported] for missing engine features and
    /// [Outcome::RunnerError] for a recoverable execution or conversion issue.
    /// An outer `Err` stops the run and preserves the caller's error.
    pub fn run<Err>(
        &self,
        execute: impl FnMut(Query<'_>) -> Result<Outcome<E::Output>, Err>,
    ) -> Result<Report, Err> {
        self.with_profile(Profile::Full).run(execute)
    }

    /// Like [Self::run], with a callback that can borrow a mutable session
    /// across an await. The caller supplies the async runtime.
    pub async fn run_async<Err>(
        &self,
        execute: impl AsyncFnMut(Query<'_>) -> Result<Outcome<E::Output>, Err>,
    ) -> Result<Report, Err> {
        self.with_profile(Profile::Full).run_async(execute).await
    }

    /// Check an unordered batch from an external executor. The batch times
    /// bound any query timestamps reported by that executor.
    pub fn check_batch(
        &self,
        observations: &[Observation<E::Output>],
        start: SystemTime,
        end: SystemTime,
    ) -> Result<Report, String> {
        self.with_profile(Profile::Full)
            .check_batch(observations, start, end)
    }
}

/// A view that uses the same selection for callbacks and external batches.
pub struct ProfiledSuite<'a, E> {
    suite: &'a Suite<E>,
    profile: Profile,
}

impl<'a, E: Expectation> ProfiledSuite<'a, E> {
    /// The cases to send to an executor, in fixture order. Send [Case::query]
    /// for each case to keep the reference answers private.
    pub fn cases(&self) -> impl Iterator<Item = &'a Case<E>> {
        self.suite
            .cases
            .iter()
            .filter(|case| self.profile.includes(case))
    }

    fn report(&self) -> Report {
        Report::new(self.profile, self.cases().count())
    }

    /// Like [Suite::run], executing only the selected cases.
    pub fn run<Err>(
        &self,
        mut execute: impl FnMut(Query<'_>) -> Result<Outcome<E::Output>, Err>,
    ) -> Result<Report, Err> {
        let mut report = self.report();
        for case in self.cases() {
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
        for case in self.cases() {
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
        for case in self.cases() {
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
    use crate::{QueryResult, registered_queries};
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
