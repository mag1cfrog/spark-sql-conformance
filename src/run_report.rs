//! Build the same scores, baseline identities and HTML for the CLI and Rust.

use crate::{
    Comparison, Expectation, FloatTolerance, InputMode, Observation, Profile, Report, Suite,
    Summary,
    coverage::{Coverage, RowComparison},
};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, io, path::Path, time::SystemTime};

/// Format version shared with the CLI baseline reader.
pub const REPORT_VERSION: u32 = 1;

/// Fingerprint the selected cases, SQL inputs and answers for baseline checks.
// Compute this separately from the executor request. Expected answers must
// affect baseline identity without being sent to the engine.
pub fn suite_sha256<T: Serialize + Expectation>(
    suite: &Suite<T>,
    profile: impl Into<Comparison>,
) -> serde_json::Result<String> {
    let Comparison {
        profile,
        float_tolerance,
    } = profile.into();
    let selected = suite.with_profile(profile);
    let cases = selected
        .cases()
        .map(|case| (case.query(), &case.expected))
        .collect::<Vec<_>>();
    let mut data =
        serde_json::to_value((&suite.spark_version, &suite.timezone, &suite.tables, cases))?;
    // Keep the legacy hash when every case still requires ordered rows.
    if selected.cases().any(|case| case.unordered) {
        let flags: Vec<_> = selected.cases().map(|case| case.unordered).collect();
        data = json!([flags, data]);
    }
    // Keep pre-profile full baselines valid. Older checkers must also reject
    // a data or schema baseline even for a selection with no error cases.
    if profile != Profile::Full {
        data = json!([profile, data]);
    }
    if !float_tolerance.is_exact() {
        data = json!([float_tolerance, data]);
    }
    hash_data(data)
}

fn hash_data(mut data: Value) -> serde_json::Result<String> {
    data.sort_all_objects();
    let digest = Sha256::digest(serde_json::to_vec(&data)?);
    Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

impl InputMode {
    /// Include the selected IPC streams in the fingerprint for Arrow runs.
    /// SQL runs keep their original fingerprints, including older baselines.
    pub fn suite_sha256<E: Expectation + Serialize>(
        self,
        suite: &Suite<E>,
        profile: impl Into<Comparison>,
    ) -> io::Result<String> {
        let comparison = profile.into();
        let sql = suite_sha256(suite, comparison)?;
        match self {
            Self::Sql => Ok(sql),
            #[cfg(feature = "arrow")]
            Self::Arrow => {
                let groups = crate::arrow::inputs::selection(
                    suite,
                    suite.with_profile(comparison).cases(),
                    |_, _| {},
                )?;
                Ok(hash_data(json!([self, sql, groups]))?)
            }
        }
    }
}

/// Results for one collection of queries, including its baseline identity.
#[derive(Serialize)]
pub struct SuiteReport {
    #[serde(skip)]
    input_mode: InputMode,
    pub name: String,
    pub spark_version: String,
    pub suite_sha256: String,
    pub(crate) coverage: Coverage,
    pub(crate) row_comparison: RowComparison,
    #[serde(skip)]
    details: Vec<Value>,
    #[serde(skip)]
    tables: std::collections::BTreeMap<String, String>,
    /// Input failures grouped by the consecutive cases they blocked.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub setup_failures: Vec<SetupFailure>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sql_diagnostics: Vec<crate::SqlDiagnostic>,
    #[serde(flatten)]
    pub report: Report,
}

/// The session failed to load one group of input views.
#[derive(Debug, Serialize)]
pub struct SetupFailure {
    pub first_case: String,
    pub ansi: bool,
    pub affected_cases: usize,
    pub reason: String,
}

/// All selected cases. The JSON report omits case details, which HTML
/// includes to show the executed SQL and both answers.
#[derive(Serialize)]
pub struct RunReport {
    report_version: u32,
    input_mode: InputMode,
    profile: Profile,
    #[serde(skip_serializing_if = "FloatTolerance::is_exact")]
    float_tolerance: FloatTolerance,
    summary: Summary,
    coverage: Coverage,
    row_comparison: RowComparison,
    suites: Vec<SuiteReport>,
    /// Optional comparison with a previous run, as produced by the CLI.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comparison: Option<Value>,
}

impl RunReport {
    /// Print the same counts and percentages as the CLI.
    pub fn print_summary(&self) {
        let summary = self.summary();
        println!("Profile: {}", self.profile);
        println!("Inputs: {}", self.input_mode);
        if !self.float_tolerance.is_exact() {
            println!(
                "Float tolerance: {}  Data matches needing tolerance: {}",
                self.float_tolerance, self.row_comparison.within_tolerance
            );
        }
        for suite in &self.suites {
            println!(
                "{}: {}/{} passed against Spark {}",
                suite.name,
                suite.report.passed(),
                suite.report.total(),
                suite.spark_version
            );
            if !suite.setup_failures.is_empty() {
                let affected: usize = suite.setup_failures.iter().map(|f| f.affected_cases).sum();
                println!(
                    "{} setup failures blocked {affected} queries",
                    suite.setup_failures.len()
                );
            }
        }
        if let Some(percent) = summary.compatibility_percent {
            println!(
                "Compatibility: {}/{} ({percent:.2}%)",
                summary.passed, summary.total
            );
        }
        self.coverage.print();
        self.row_comparison.print();
        if summary.passed != summary.total {
            println!(
                "Value mismatch: {}  Type mismatch: {}  Error mismatch: {}  Unsupported: {}  Input error: {}  Engine error: {}  Timeout: {}  Runner error: {}",
                summary.value_mismatch,
                summary.type_mismatch,
                summary.error_mismatch,
                summary.unsupported,
                summary.input_error,
                summary.engine_error,
                summary.timeout,
                summary.runner_error
            );
        }
    }

    /// Combine collections with the same Spark release, profile, float bounds and input mode.
    pub fn from_suites(suites: Vec<SuiteReport>) -> io::Result<Self> {
        let first = suites.first().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "no cases matched the selection",
            )
        })?;
        let profile = first.report.profile();
        let float_tolerance = first.report.float_tolerance();
        let input_mode = first.input_mode;
        let mut seen = std::collections::BTreeSet::new();
        for s in &suites {
            if s.spark_version != first.spark_version {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "all collections must use the same Spark version",
                ));
            }
            if s.report.float_tolerance() != float_tolerance {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "all collections must use the same float tolerance",
                ));
            }
            if s.input_mode != input_mode {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "all collections must use the same input mode",
                ));
            }
            if s.report.profile() != profile || !seen.insert(&s.name) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "each collection must appear once and use the same profile",
                ));
            }
        }
        Ok(Self {
            report_version: REPORT_VERSION,
            input_mode,
            profile,
            float_tolerance,
            summary: Summary::from_reports(suites.iter().map(|s| &s.report)),
            coverage: Coverage::combine(&suites),
            row_comparison: RowComparison::combine(&suites),
            suites,
            comparison: None,
        })
    }

    /// Exact Spark release used by every collection in this run.
    pub fn spark_version(&self) -> &str {
        &self.suites[0].spark_version
    }
    pub fn summary(&self) -> &Summary {
        &self.summary
    }
    pub fn profile(&self) -> Profile {
        self.profile
    }
    pub fn float_tolerance(&self) -> FloatTolerance {
        self.float_tolerance
    }
    pub fn input_mode(&self) -> InputMode {
        self.input_mode
    }
    /// Results for queries where Spark returned rows. Both comparisons
    /// are based on the same executions.
    pub fn row_comparison(&self) -> &RowComparison {
        &self.row_comparison
    }
    pub fn suites(&self) -> &[SuiteReport] {
        &self.suites
    }
    pub fn is_success(&self) -> bool {
        self.summary.total > 0 && self.summary.passed == self.summary.total
    }

    /// Save a compact report that the CLI can read with --baseline.
    pub fn write_json(&self, path: impl AsRef<Path>) -> io::Result<()> {
        fs::write(path, serde_json::to_vec(self)?)
    }

    /// Build a self-contained HTML report with the SQL and results.
    pub fn to_html(&self) -> String {
        let mut data = json!(self);
        for (index, suite) in self.suites.iter().enumerate() {
            data["suites"][index]["cases"] = json!(suite.details);
            data["suites"][index]["tables"] = json!(suite.tables);
        }
        // SQL, values and engine messages must never close the script tag.
        let payload = data.to_string().replace('<', "\\u003c");
        include_str!("report.html").replace("__REPORT__", &payload)
    }

    pub fn write_html(&self, path: impl AsRef<Path>) -> io::Result<()> {
        fs::write(path, self.to_html())
    }
}

impl SuiteReport {
    /// Score the selected observations and retain details for HTML. The time
    /// range must enclose every query's reported execution window.
    pub fn check<E: Expectation + Serialize>(
        name: &str,
        suite: Suite<E>,
        profile: impl Into<Comparison>,
        input_mode: InputMode,
        observations: &[Observation<E::Output>],
        window: std::ops::RangeInclusive<SystemTime>,
    ) -> io::Result<Self>
    where
        E::Output: Serialize,
    {
        Self::score(name, suite, profile, input_mode, observations, window, true)
    }

    /// Score the same observations for text and JSON output without storing
    /// SQL and formatted answers for the HTML case browser. The baseline
    /// fingerprint, scores and failure list are identical to [Self::check].
    pub fn check_summary<E: Expectation + Serialize>(
        name: &str,
        suite: Suite<E>,
        profile: impl Into<Comparison>,
        input_mode: InputMode,
        observations: &[Observation<E::Output>],
        window: std::ops::RangeInclusive<SystemTime>,
    ) -> io::Result<Self>
    where
        E::Output: Serialize,
    {
        Self::score(
            name,
            suite,
            profile,
            input_mode,
            observations,
            window,
            false,
        )
    }

    fn score<E: Expectation + Serialize>(
        name: &str,
        mut suite: Suite<E>,
        profile: impl Into<Comparison>,
        input_mode: InputMode,
        observations: &[Observation<E::Output>],
        window: std::ops::RangeInclusive<SystemTime>,
        retain_details: bool,
    ) -> io::Result<Self>
    where
        E::Output: Serialize,
    {
        let comparison = profile.into();
        suite.cases.retain(|case| comparison.profile.includes(case));
        if suite.cases.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "no cases matched the selection",
            ));
        }
        let report = suite
            .with_profile(comparison)
            .check_batch(observations, *window.start(), *window.end())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let (coverage, row_comparison, details) =
            Coverage::for_suite(&suite, &report, observations, retain_details)?;
        Ok(Self {
            name: name.into(),
            suite_sha256: input_mode.suite_sha256(&suite, comparison)?,
            input_mode,
            spark_version: suite.spark_version,
            tables: if retain_details {
                suite.tables
            } else {
                Default::default()
            },
            report,
            coverage,
            row_comparison,
            details,
            setup_failures: vec![],
            sql_diagnostics: vec![],
        })
    }
}
