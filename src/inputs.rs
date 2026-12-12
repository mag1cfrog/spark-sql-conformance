//! Set up each session with Spark SQL views or their materialized contents.

use crate::{Case, Suite, View};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fmt, io};

/// How the engine receives input tables. The query itself is always SQL.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum InputMode {
    /// Execute each input view's SELECT in the engine under test.
    #[default]
    Sql,
    /// Load the rows that Spark produced for each input view.
    #[cfg(feature = "arrow")]
    Arrow,
}

impl fmt::Display for InputMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Sql => "sql",
            #[cfg(feature = "arrow")]
            Self::Arrow => "arrow",
        })
    }
}

impl InputMode {
    /// Build a CLI batch from the selected cases, without any expected answers.
    pub fn request<T>(self, suite: &Suite<T>, name: &str) -> io::Result<Value> {
        let mut batch = match self {
            Self::Sql => json!({
                "tables": suite.tables,
                "cases": suite.cases.iter().map(Case::query).collect::<Vec<_>>(),
            }),
            #[cfg(feature = "arrow")]
            Self::Arrow => crate::arrow::inputs::request(suite)?,
        };
        batch["spark_version"] = json!(suite.spark_version);
        batch["timezone"] = json!(suite.timezone);
        if name != "registered" {
            batch["suite"] = json!(name);
        }
        Ok(batch)
    }
}

impl<T> Suite<T> {
    pub(crate) fn input_views(&self, case: &Case<T>) -> Vec<View> {
        self.tables
            .iter()
            .map(|(name, sql)| View {
                name: name.clone(),
                sql: sql.clone(),
            })
            .chain(case.views.iter().cloned())
            .collect()
    }
}
