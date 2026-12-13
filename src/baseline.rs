//! Compare only runs over identical Spark inputs and expectations.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use spark_sql_conformance::{
    FailureKind, FloatTolerance, InputMode, Profile, SparkVersion, Suite, Summary,
};

use super::{REPORT_VERSION, SuiteReport};

#[derive(Deserialize)]
pub(super) struct Baseline {
    report_version: u32,
    #[serde(default)]
    profile: Profile,
    #[serde(default)]
    float_tolerance: FloatTolerance,
    // An SQL-only build must also recognize a saved Arrow baseline.
    #[serde(default = "default_inputs")]
    input_mode: String,
    suites: Vec<SavedSuite>,
    summary: Summary,
}

fn default_inputs() -> String {
    InputMode::Sql.to_string()
}

// Baselines only need the identity and the original pass/fail decisions.
struct SavedSuite {
    name: String,
    spark_version: String,
    suite_sha256: String,
    report: spark_sql_conformance::Report,
}

impl<'de> Deserialize<'de> for SavedSuite {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Identity {
            name: String,
            spark_version: String,
            suite_sha256: String,
        }
        // Read both views from the original JSON. Serde flatten buffers the
        // report and loses numeric types with serde_json/arbitrary_precision.
        let raw = <&serde_json::value::RawValue>::deserialize(de)?.get();
        let id: Identity = serde_json::from_str(raw).map_err(D::Error::custom)?;
        Ok(Self {
            name: id.name,
            spark_version: id.spark_version,
            suite_sha256: id.suite_sha256,
            report: serde_json::from_str(raw).map_err(D::Error::custom)?,
        })
    }
}

#[test]
fn saved_suite_reads_tolerance_and_percentage_from_json() {
    let suite: SavedSuite = serde_json::from_str(r#"{
        "name":"apache","spark_version":"4.3.0","suite_sha256":"test",
        "profile":"data","float_tolerance":{"absolute":0.0,"relative":1e-12},
        "summary":{"total":1,"passed":1,"compatibility_percent":100.0,
            "value_mismatch":0,"type_mismatch":0,"error_mismatch":0,"unsupported":0,"runner_error":0},
        "failures":[]
    }"#).unwrap();
    assert_eq!(suite.report.profile(), Profile::Data);
    assert_eq!(suite.report.float_tolerance().relative(), 1e-12);
}

impl Baseline {
    pub(super) fn load(
        path: &Path,
        profile: Profile,
        input_mode: InputMode,
        version: SparkVersion,
        tolerance: FloatTolerance,
    ) -> Result<Self, String> {
        let raw = fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let saved: Self =
            serde_json::from_slice(&raw).map_err(|e| format!("{}: {e}", path.display()))?;
        if saved.report_version != REPORT_VERSION {
            return Err(format!(
                "unsupported report version {}",
                saved.report_version
            ));
        }
        if saved.input_mode != input_mode.to_string() {
            return Err(format!(
                "baseline uses {} inputs, requested {input_mode}",
                saved.input_mode
            ));
        }
        if saved.profile != profile {
            return Err(format!(
                "baseline uses profile {}, requested {profile}",
                saved.profile
            ));
        }
        if saved.float_tolerance != tolerance {
            return Err(format!(
                "baseline uses float tolerance {}, requested {tolerance}",
                saved.float_tolerance
            ));
        }
        let mut names = BTreeSet::new();
        let mut total = 0usize;
        for s in &saved.suites {
            if s.spark_version != version.as_str() {
                return Err(format!(
                    "baseline suite {} uses Spark {}, requested {version}",
                    s.name, s.spark_version
                ));
            }
            if s.report.float_tolerance() != tolerance {
                return Err(format!(
                    "inconsistent float tolerance in baseline suite {}",
                    s.name
                ));
            }
            if s.report.profile() != profile {
                return Err(format!("inconsistent profile in baseline suite {}", s.name));
            }
            if !names.insert(&s.name) {
                return Err(format!("duplicate suite {}", s.name));
            }
            total = total.checked_add(s.report.total()).ok_or("invalid total")?;
        }
        if total == 0
            || !saved
                .summary
                .matches_reports(saved.suites.iter().map(|s| &s.report))
        {
            return Err("summary does not match suites".into());
        }
        Ok(saved)
    }

    pub(super) fn check<T>(
        &self,
        name: &str,
        suite: &Suite<T>,
        digest: &str,
    ) -> Result<(), String> {
        let saved = self
            .suites
            .iter()
            .find(|s| s.name == name)
            .ok_or_else(|| format!("baseline is missing suite {name}"))?;
        if saved.spark_version != suite.spark_version
            || saved.suite_sha256 != digest
            || saved.report.total() != suite.cases.len()
        {
            return Err(
                "baseline covers a different Spark version, selection or reference data".into(),
            );
        }
        let keys: BTreeSet<_> = suite
            .cases
            .iter()
            .map(|c| (c.id.as_str(), c.ansi))
            .collect();
        for f in saved.report.failures() {
            if !keys.contains(&(f.id.as_str(), f.ansi)) {
                return Err(format!("unknown baseline case {} ANSI={}", f.id, f.ansi));
            }
        }
        Ok(())
    }

    pub(super) fn compare(&self, reports: &[SuiteReport]) -> Result<Comparison, String> {
        if reports.len() != self.suites.len() {
            return Err("baseline covers a different set of suites".into());
        }
        let mut diff = Comparison::default();
        for current in reports {
            let previous = self
                .suites
                .iter()
                .find(|s| s.name == current.name)
                .ok_or("missing baseline suite")?;
            let mut prior: BTreeMap<_, _> = previous
                .report
                .failures()
                .iter()
                .map(|f| ((f.id.as_str(), f.ansi), f.kind))
                .collect();
            for f in current.report.failures() {
                let before = prior.remove(&(f.id.as_str(), f.ansi));
                let list = match before {
                    None => &mut diff.regressions,
                    Some(kind) if kind != f.kind => &mut diff.changed_failures,
                    _ => {
                        diff.unchanged_failures += 1;
                        continue;
                    }
                };
                list.push(Change {
                    suite: current.name.clone(),
                    id: f.id.clone(),
                    ansi: f.ansi,
                    before,
                    after: Some(f.kind),
                });
            }
            for ((id, ansi), kind) in prior {
                diff.fixes.push(Change {
                    suite: current.name.clone(),
                    id: id.into(),
                    ansi,
                    before: Some(kind),
                    after: None,
                });
            }
        }
        Ok(diff)
    }
}

#[derive(Default, Serialize)]
pub(super) struct Comparison {
    regressions: Vec<Change>,
    changed_failures: Vec<Change>,
    fixes: Vec<Change>,
    unchanged_failures: usize,
}

#[derive(Serialize)]
struct Change {
    suite: String,
    id: String,
    ansi: bool,
    before: Option<FailureKind>,
    after: Option<FailureKind>,
}

impl Comparison {
    pub(super) fn passes(&self, summary: &Summary) -> bool {
        self.regressions.is_empty()
            && self.changed_failures.is_empty()
            && !summary.has_execution_errors()
    }

    pub(super) fn changed_cases(&self) -> BTreeSet<(&str, &str, bool)> {
        self.regressions
            .iter()
            .chain(&self.changed_failures)
            .map(|change| (change.suite.as_str(), change.id.as_str(), change.ansi))
            .collect()
    }

    pub(super) fn print(&self) {
        println!(
            "Regressions: {}  Changed failures: {}  Fixes: {}  Unchanged failures: {}",
            self.regressions.len(),
            self.changed_failures.len(),
            self.fixes.len(),
            self.unchanged_failures
        );
        for c in &self.fixes {
            println!("Fixed {}: {} ANSI={}", c.suite, c.id, c.ansi);
        }
    }
}
