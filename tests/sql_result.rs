use serde_json::{Value, json};
use spark_sql_conformance::{Outcome, QueryResult, SqlResult, TypedRows, apache_queries};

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
