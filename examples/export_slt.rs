//! Export this suite to the Apache datafusion-spark PySpark runner.
//! Its type letters group integer widths and decimal precisions together.
//! Use the Rust fixture to check exact types and column names.

use std::error::Error;

fn main() -> Result<(), Box<dyn Error>> {
    let suite = spark_sql_conformance::registered_queries()?;
    println!(
        "statement ok\nSET datafusion.execution.time_zone = '{}';\n",
        suite.timezone
    );
    for (name, sql) in suite.tables {
        println!("statement ok\nCREATE TABLE {name} AS {sql};\n");
    }
    let mut ansi = None;
    for case in suite.cases {
        if ansi != Some(case.ansi) {
            ansi = Some(case.ansi);
            println!(
                "statement ok\nSET datafusion.execution.enable_ansi_mode = {};\n",
                case.ansi
            );
        }
        let mut types = String::new();
        for field in case.expected.schema {
            types.push(match field.data_type.as_str() {
                "integer" | "long" => 'I',
                "string" => 'T',
                "double" => 'R',
                ty if ty.starts_with("decimal(") => 'R',
                ty => return Err(format!("unsupported Spark type {ty}").into()),
            });
        }
        println!(
            "# {} ANSI={}\nquery {types}\n{};\n----",
            case.id, case.ansi, case.sql
        );
        for row in case.expected.rows {
            let mut cells = Vec::new();
            for value in &row {
                match value.as_deref() {
                    None => cells.push("NULL"),
                    Some(s) if s.is_empty() || s == "NULL" || s.contains(char::is_whitespace) => {
                        return Err(format!("ambiguous SLT value in {}: {s:?}", case.id).into());
                    }
                    Some(s) => cells.push(s),
                }
            }
            println!("{}", cells.join(" "));
        }
        println!();
    }
    Ok(())
}
