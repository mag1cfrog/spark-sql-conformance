//! Apply the same SQL error policy to engine callbacks and CLI replies.

use crate::{SqlDiagnostic, leading_sql_condition};

pub(crate) fn resolve(
    id: &str,
    ansi: bool,
    message: String,
    condition: Option<String>,
    diagnostics: &mut Vec<SqlDiagnostic>,
) -> Result<String, &'static str> {
    let code = match condition {
        Some(code) if code.trim().is_empty() || code.contains(['[', ']']) => {
            return Err("expected a nonempty condition without brackets");
        }
        Some(code) => code,
        None => match leading_sql_condition(&message) {
            Some(code) => code.to_owned(),
            None => return Ok(message),
        },
    };
    diagnostics.push(SqlDiagnostic {
        id: id.to_owned(),
        ansi,
        message,
        condition: code.clone(),
    });
    Ok(code)
}
