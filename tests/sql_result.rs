use serde_json::{Value, json};
use spark_sql_conformance::{
    Outcome, QueryResult, SparkSuite, SqlResult, TypedRows, apache_queries, documented_examples,
};

#[test]
fn variant_numbers_score_the_same_through_both_rust_interfaces() -> std::io::Result<()> {
    let id = "scalar.variant.parse_json/01";
    let mut cases = documented_examples()?;
    cases.cases.retain(|c| c.id == id);
    let text = r#"{"b":0.8,"a":1.0}"#;
    for cell in [
        SqlResult::variant_cell(serde_json::from_str(text)?),
        SqlResult::variant_json(text)?,
    ] {
        let typed = cases.run(|_| {
            Ok::<_, std::io::Error>(Outcome::Success {
                result: TypedRows {
                    types: vec![json!("variant")],
                    rows: vec![vec![cell.clone()]],
                },
            })
        })?;
        let shared = SparkSuite::documented().with_case(id).run(|_| {
            Ok(SqlResult {
                names: vec!["v".into()],
                types: vec![json!("variant")],
                rows: vec![vec![cell.clone()]],
            })
        })?;
        assert_eq!((typed.passed(), shared.summary().passed), (2, 2));
    }
    Ok(())
}

#[test]
fn variant_json_preserves_keys_and_rejects_ambiguous_objects() {
    for key in [
        "$serde_json::private::Number",
        "$serde_json::private::RawValue",
    ] {
        let raw = format!(r#"[{{"{key}":"6.12"}}]"#);
        let cell = SqlResult::variant_json(&raw).unwrap();
        assert_eq!(cell[0][key], "6.12");
        assert_eq!(cell.to_string(), raw);
    }
    let text = r#"{"x":[{"$serde_json::private::RawValue":"6.12","v":6.12000000000000001}]}"#;
    assert_eq!(
        SqlResult::variant_json(text).unwrap(),
        json!({"$variant":text})
    );
    let result = QueryResult::try_from(SqlResult {
        names: vec!["v".into()],
        types: vec![json!("variant")],
        rows: vec![vec![SqlResult::variant_json(text).unwrap()]],
    })
    .unwrap();
    assert_eq!(result.rows[0][0].as_deref(), Some(text));
    for invalid in [
        r#"{"x":0,"\u0078":1}"#,
        "[1,]",
        "[0 1]",
        r#"{"x":1,}"#,
        "1 2",
        "",
    ] {
        assert!(SqlResult::variant_json(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn common_rows_match_apache_golden_text() -> Result<(), Box<dyn std::error::Error>> {
    let suite = apache_queries()?;
    for (id, types, row) in [
        (
            "csv-functions.sql#1",
            json!([{"type":"struct","fields":[
                {"name":"a","type":"integer"},{"name":"f","type":"float"}
            ]}]),
            json!([[1, 314.0 / 100.0]]),
        ),
        (
            "inline-table.sql#19",
            json!(["timestamp",{"type":"array","elementType":"timestamp"}]),
            json!([
                "1991-12-06T00:00:00",
                ["1991-12-06T01:00:00", "1991-12-06T12:00:00"]
            ]),
        ),
        (
            "interval.sql#123",
            json!([{"type":"map","keyType":"integer","valueType":"interval day"}]),
            json!([[[2, 1814400000000_i64], [1, 86400000000_i64]]]),
        ),
        (
            "interval.sql#263",
            json!([{"type":"array","elementType":"interval year to month"}]),
            json!([[
                "INTERVAL '1-0' YEAR TO MONTH",
                "INTERVAL '0-1' YEAR TO MONTH"
            ]]),
        ),
        (
            "typeCoercion/native/mapZipWith.sql#17",
            json!([{"type":"map","keyType":"float","valueType":{
            "type":"struct","fields":[{"name":"v1","type":"integer"},{"name":"v2","type":"integer"}]}}]),
            json!([[["nan", [1, 2]]]]),
        ),
    ] {
        let case = suite.cases.iter().find(|c| c.id == id).unwrap();
        let Outcome::Success { result } = &case.expected else {
            panic!("missing rows for {id}")
        };
        let actual: SqlResult = serde_json::from_value(json!({
            "names":result.schema.iter().map(|c|&c.name).collect::<Vec<_>>(),
            "types":types,"rows":[row]
        }))?;
        assert_eq!(actual.into_outcome::<QueryResult>()?, case.expected, "{id}");
    }
    Ok(())
}

#[test]
fn floats_preserve_width_sign_and_subnormals_in_json() {
    let rows: SqlResult = serde_json::from_str(
        r#"{
        "names":["f","d","a"],"types":["float","double",{"type":"array","elementType":"double"}],
        "rows":[[0.1,-0.0,[5e-324,"inf","-inf","nan",null]]]
    }"#,
    )
    .unwrap();
    let result = TypedRows::try_from(rows).unwrap();
    assert_eq!(
        json!(result.rows),
        json!([[
            "0x1.99999a0000000p-4",
            "-0x0.0p+0",
            ["0x0.0000000000001p-1022", "inf", "-inf", "nan", null]
        ]])
    );
}

#[test]
fn invalid_width_types_and_nested_cells_do_not_silently_pass() {
    for (types, rows) in [
        (json!(["long", "long"]), json!([])),
        (json!(["integer"]), json!([[1, 2]])),
        (json!(["integer"]), json!([["1"]])),
        (json!(["array<string>"]), json!([["[\"c\",\"d\"]"]])),
        (json!(["time(2)"]), json!([["00:00:00.123456"]])),
        (json!(["date"]), json!([["2023-02-29"]])),
        (json!(["duration(us)"]), json!([["not a number"]])),
        (json!(["interval day"]), json!([[1]])),
        (json!(["byte"]), json!([[128]])),
        (json!(["float"]), json!([[1.0e200]])),
        (json!(["interval day"]), json!([["1 00:00:00.000000000"]])),
        (json!([{"type":"array"}]), json!([])),
        (
            json!([{"type":"array","elementType":"int,float"}]),
            json!([]),
        ),
        (
            json!([{"type":"map","keyType":"int:f","valueType":"long"}]),
            json!([[null]]),
        ),
        (json!(["decimal(2,0),f:float"]), json!([])),
        (json!(["decimal(2,3)"]), json!([[null]])),
        (
            json!([{"type":"struct","fields":[{"name":"id","type":"integer"}]}]),
            json!([[[]]]),
        ),
        (
            json!([{"type":"map","keyType":"integer","valueType":"long"}]),
            json!([[[[null, 0]]]]),
        ),
    ] {
        let result = || {
            serde_json::from_value::<SqlResult>(json!({"names":["n"],"types":types,"rows":rows}))
                .unwrap()
        };
        assert!(TypedRows::try_from(result()).is_err());
        assert!(QueryResult::try_from(result()).is_err());
    }
}

#[test]
fn a_scalar_type_cannot_add_another_struct_field() -> std::io::Result<()> {
    use spark_sql_conformance::Profile;

    for profile in [Profile::Data, Profile::Schema, Profile::Full] {
        let run = SparkSuite::apache()
            .with_profile(profile)
            .with_case("csv-functions.sql#1")
            .run(|_| {
                Ok(SqlResult {
                    names: vec!["from_csv(1, 3.14)".into()],
                    types: vec![
                        json!({"type":"struct","fields":[{"name":"a","type":"int,f:float"}]}),
                    ],
                    rows: vec![vec![json!([r#"1,"f":3.14"#])]],
                })
            })?;
        assert_eq!(run.summary().runner_error, 1);
        assert_eq!(run.summary().passed, 0);
    }
    Ok(())
}

#[test]
fn nulls_and_strings_stay_distinct() {
    let input = SqlResult {
        names: vec!["x".into()],
        types: vec![Value::from("string")],
        rows: vec![vec![Value::Null], vec!["NULL".into()], vec!["".into()]],
    };
    let actual = QueryResult::try_from(input).unwrap();
    assert_eq!(json!(actual.rows), json!([[null], ["NULL"], [""]]));
}

#[test]
fn nested_quotes_cannot_merge_two_elements_into_one() {
    use spark_sql_conformance::Profile;
    let mut suite = apache_queries().unwrap();
    suite.cases.retain(|case| case.id == "max-min-by-k.sql#12");
    for profile in [Profile::Data, Profile::Full] {
        for (items, passed) in [(json!(["c", "d"]), 1), (json!([r#"c","d"#]), 0)] {
            let report = suite
                .with_profile(profile)
                .run(|_| {
                    SqlResult {
                        names: vec!["max_by(x, y, 2)".into()],
                        types: vec![
                            json!({"type":"array","elementType":"string","containsNull":false}),
                        ],
                        rows: vec![vec![items.clone()]],
                    }
                    .into_outcome()
                })
                .unwrap();
            assert_eq!(report.passed(), passed);
        }
    }
    // Hive preserves literal quotes around the text 2 in xml-functions.sql#17.
    let xml = SqlResult {
        names: vec!["v".into()],
        types: vec![json!({"type":"struct","fields":[{"name":"b","type":"string"}]})],
        rows: vec![vec![json!(["\"2\""])]],
    };
    assert_eq!(
        QueryResult::try_from(xml).unwrap().rows[0][0].as_deref(),
        Some(r#"{"b":""2""}"#)
    );
}

#[test]
fn iso_fractions_have_the_same_meaning_at_different_widths() {
    for (input, expected) in [
        (".455", ".455000"),
        (".455000000", ".455000"),
        (".000", ""),
        (".000000001", ".000000001"),
    ] {
        let result = || SqlResult {
            names: vec!["ts".into()],
            types: vec![json!("timestamp")],
            rows: vec![vec![json!(format!("2022-02-25T01:02:03{input}"))]],
        };
        assert_eq!(
            json!(QueryResult::try_from(result()).unwrap().rows),
            json!([[format!("2022-02-25 01:02:03{expected}")]])
        );
        assert_eq!(
            json!(TypedRows::try_from(result()).unwrap().rows),
            json!([[format!("2022-02-25T01:02:03{expected}")]])
        );
    }
}

#[test]
fn variant_text_keeps_nulls_precision_and_array_order() {
    let mut data: SqlResult = serde_json::from_str(
        r#"{
        "names":["v"],"types":["variant"],
        "rows":[[null],[{"$variant":null}],[{"$variant":{"$variant":null}}]]
    }"#,
    )
    .unwrap();
    data.rows.push(vec![
        SqlResult::variant_json(r#"{"z":3,"a":[{"y":false,"x":6.12000000000000001},null,1]}"#)
            .unwrap(),
    ]);
    let result = QueryResult::try_from(data).unwrap();
    assert_eq!(result.rows[0][0], None);
    assert_eq!(result.rows[1][0].as_deref(), Some("null"));
    assert_eq!(result.rows[2][0].as_deref(), Some(r#"{"$variant":null}"#));
    assert_eq!(
        result.rows[3][0].as_deref(),
        Some(r#"{"a":[{"x":6.12000000000000001,"y":false},null,1],"z":3}"#)
    );
}

#[test]
fn malformed_nested_cells_cannot_change_the_number_of_elements() {
    for (ty, cells) in [
        ("int", json!(["1,2,3"])),
        ("int", json!(["1", "2", "null"])),
        ("smallint", json!(["null"])),
        ("tinyint", json!([128])),
        ("bigint", json!(["7"])),
        (
            "interval year to month",
            json!(["INTERVAL '1-0,0-1' YEAR TO MONTH"]),
        ),
        ("interval month", json!(["INTERVAL '0-12' YEAR TO MONTH"])),
        ("interval year", json!(["INTERVAL '1-1' YEAR TO MONTH"])),
        (
            "interval month",
            json!(["INTERVAL '178956970-8' YEAR TO MONTH"]),
        ),
        ("decimal(4,1)", json!(["1.0,2.0"])),
    ] {
        let result = || SqlResult {
            names: vec!["x".into()],
            types: vec![json!({"type":"array","elementType":ty})],
            rows: vec![vec![cells.clone()]],
        };
        assert!(QueryResult::try_from(result()).is_err(), "{ty} {cells}");
        assert!(TypedRows::try_from(result()).is_err(), "{ty} {cells}");
    }
}

#[test]
fn variant_numbers_preserve_significant_digits_without_expanding_extreme_exponents() {
    let input = SqlResult {
        names: vec!["v".into()],
        types: vec![json!("variant")],
        rows: vec![vec![
            SqlResult::variant_json(
                "[6.120,6.12e0,612e-2,0.0612e2,1.0,1.200e1,-0.12e-2,0.000,-1e38,1e100000]",
            )
            .unwrap(),
        ]],
    };
    let result = QueryResult::try_from(input).unwrap();
    assert_eq!(
        result.rows[0][0].as_deref(),
        Some(
            "[6.12,6.12,6.12,6.12,1,12,-0.0012,0,-100000000000000000000000000000000000000,1e100000]"
        )
    );
}

#[test]
fn exact_numbers_accept_spark_limits_and_reject_out_of_range_cells() {
    for (ty, text, valid) in [
        (
            "interval month",
            "INTERVAL '-178956970-8' YEAR TO MONTH",
            true,
        ),
        (
            "interval year to month",
            "INTERVAL '178956970-7' YEAR TO MONTH",
            true,
        ),
        ("interval year", "INTERVAL '-1-0' YEAR TO MONTH", true),
        ("decimal(4,1)", "-999.9", true),
        ("decimal(4,1)", "1000.0", false),
        ("decimal(4,1)", "1.20", false),
        ("decimal(10,10)", "0E-10", true),
        ("decimal(10,10)", "-1.230E-7", true),
        ("decimal(10,10)", "not a decimal", false),
    ] {
        let result = SqlResult {
            names: vec!["x".into()],
            types: vec![json!(ty)],
            rows: vec![vec![json!(text)]],
        };
        assert_eq!(TypedRows::try_from(result).is_ok(), valid, "{ty} {text}");
    }
}

#[test]
fn explicit_variant_text_distinguishes_a_number_from_a_string_and_rejects_bad_json() {
    let result = |value: Value| SqlResult {
        names: vec!["v".into()],
        types: vec![json!("variant")],
        rows: vec![vec![value]],
    };
    for (cell, expected) in [
        (json!({"$variant":"6.120"}), "6.12"),
        (json!("6.12"), r#""6.12""#),
        (
            SqlResult::variant_cell(json!({"$variant":"6.12"})),
            r#"{"$variant":"6.12"}"#,
        ),
        (
            SqlResult::variant_json(r#"{"b":0,"a":[2,1]}"#).unwrap(),
            r#"{"a":[2,1],"b":0}"#,
        ),
    ] {
        assert_eq!(
            QueryResult::try_from(result(cell)).unwrap().rows[0][0].as_deref(),
            Some(expected)
        );
    }
    for bad in [json!({"$variant":"0,1"}), json!({"$variant":1})] {
        assert!(QueryResult::try_from(result(bad)).is_err());
    }
}

#[test]
fn only_utc_timestamps_accept_explicit_utc_suffixes() {
    let result = |name: &str, suffix: &str| SqlResult {
        names: vec!["t".into()],
        types: vec![name.into()],
        rows: vec![vec![format!("2020-01-02T03:04:05.012{suffix}").into()]],
    };
    for suffix in ["Z", "+00:00"] {
        assert_eq!(
            TypedRows::try_from(result("timestamp", suffix))
                .unwrap()
                .rows[0][0],
            "2020-01-02T03:04:05.012000"
        );
        assert_eq!(
            QueryResult::try_from(result("timestamp", suffix))
                .unwrap()
                .rows[0][0]
                .as_deref(),
            Some("2020-01-02 03:04:05.012000")
        );
        assert!(TypedRows::try_from(result("timestamp_ntz", suffix)).is_err());
    }
    for suffix in ["+01:00", "-07:00", "Z+00:00", "+00:00Z"] {
        assert!(TypedRows::try_from(result("timestamp", suffix)).is_err());
    }
}

#[test]
fn legacy_schemas_accept_diagnostics_without_mixing_result_formats() {
    let mut row = json!({"schema":[],"rows":[[]],"elapsed_ms":1,"stats":{"memory":20}});
    assert!(serde_json::from_value::<QueryResult>(row.clone()).is_ok());
    for field in ["names", "types", "ipc_base64"] {
        row[field] = Value::Null;
        assert!(serde_json::from_value::<QueryResult>(row.clone()).is_err());
        row.as_object_mut().unwrap().remove(field);
    }
}
