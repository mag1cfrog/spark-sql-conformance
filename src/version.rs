//! Spark reference data bundled with the checker.

use std::{fmt, io, str::FromStr};

use serde::de::DeserializeOwned;

use crate::{Outcome, QueryResult, Suite, TypedRows};

/// The Spark release whose answers the engine must match.
///
/// The default stays at Spark 4.2.0. Select a release explicitly to pin a test.
/// Use [SparkVersion::ALL] to run the same engine against every bundled release.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum SparkVersion {
    /// Apache Spark 4.2.0.
    #[default]
    V4_2,
    /// Apache Spark 4.3.0.
    V4_3,
}

struct Snapshot {
    version: &'static str,
    registered: &'static str,
    documented: &'static str,
    apache: &'static str,
    regressions: &'static str,
    #[cfg(feature = "arrow")]
    arrow: &'static std::sync::LazyLock<serde_json::Result<crate::arrow::inputs::Bundle>>,
}

// Keep each version's SQL, answers and streams together. Only the selected
// suite is decoded. SQL-only builds omit the IPC streams entirely.
macro_rules! snapshot {
    ($version:literal) => {{
        macro_rules! fixture {
            ($file:literal) => {
                include_str!(concat!(
                    "../fixtures/references/",
                    $version,
                    "/",
                    $file,
                    ".json"
                ))
            };
        }
        #[cfg(feature = "arrow")]
        static ARROW: std::sync::LazyLock<serde_json::Result<crate::arrow::inputs::Bundle>> =
            std::sync::LazyLock::new(|| serde_json::from_str(fixture!("arrow-inputs")));
        Snapshot {
            version: $version,
            registered: fixture!("registered-queries"),
            documented: fixture!("documented"),
            apache: fixture!("apache"),
            regressions: fixture!("regressions"),
            #[cfg(feature = "arrow")]
            arrow: &ARROW,
        }
    }};
}

impl SparkVersion {
    /// Bundled releases in ascending order.
    pub const ALL: &'static [Self] = &[Self::V4_2, Self::V4_3];

    fn snapshot(self) -> Snapshot {
        match self {
            Self::V4_2 => snapshot!("4.2.0"),
            Self::V4_3 => snapshot!("4.3.0"),
        }
    }

    /// The exact release identifier used in requests, reports and baselines.
    pub fn as_str(self) -> &'static str {
        self.snapshot().version
    }

    fn decode<T: DeserializeOwned>(self, raw: &str) -> serde_json::Result<Suite<T>> {
        let suite: Suite<T> = serde_json::from_str(raw)?;
        if suite.spark_version != self.as_str() {
            return Err(serde::de::Error::custom(format!(
                "expected a Spark {self} fixture, found Spark {}",
                suite.spark_version
            )));
        }
        Ok(suite)
    }

    /// Load queries over the two shared input tables.
    pub fn registered_queries(self) -> serde_json::Result<Suite> {
        self.decode(self.snapshot().registered)
    }

    /// Load function examples with both ANSI settings.
    pub fn documented_examples(self) -> serde_json::Result<Suite<Outcome<TypedRows>>> {
        self.decode(self.snapshot().documented)
    }

    /// Load queries and golden answers from Spark's SQLQueryTestSuite.
    pub fn apache_queries(self) -> serde_json::Result<Suite<Outcome<QueryResult>>> {
        self.decode(self.snapshot().apache)
    }

    /// Load standalone SQL regressions with both ANSI settings.
    pub fn regression_queries(self) -> serde_json::Result<Suite<Outcome<QueryResult>>> {
        self.decode(self.snapshot().regressions)
    }

    #[cfg(feature = "arrow")]
    pub(crate) fn arrow_inputs(self) -> io::Result<&'static crate::arrow::inputs::Bundle> {
        self.snapshot()
            .arrow
            .as_ref()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
    }
}

impl fmt::Display for SparkVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SparkVersion {
    type Err = io::Error;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .iter()
            .copied()
            .find(|v| v.as_str() == raw)
            .ok_or_else(|| {
                let choices = Self::ALL
                    .iter()
                    .map(Self::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unsupported Spark version {raw:?}, expected one of {choices}"),
                )
            })
    }
}
