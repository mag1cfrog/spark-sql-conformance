# /// script
# requires-python = ">=3.10"
# dependencies = ["pyspark==4.2.0"]
# ///
"""Capture Spark answers for queries over the customers and active views."""
import json
from pathlib import Path


# The input queries check all nine customers and the three active IDs.
CUSTOMERS = """
SELECT * FROM VALUES (1,NULL,NULL), (2,'a',NULL), (3,'z',NULL),
    (4,NULL,'us-west'), (5,'a','us-west'), (6,'z','us-west'),
    (7,NULL,'us-east'), (8,'a','us-east'), (9,'z','us-east')
    AS t(id,customer_name,region)
"""
ACTIVE = """
SELECT * FROM VALUES (1,'file-a-1'), (3,'file-b-3'), (4,'file-b-4')
    AS t(id,customer_name)
"""
QUERIES = {
    "partition_input": """
        SELECT id, customer_name, region FROM customers ORDER BY id""",
    "deleted_input": """
        SELECT id, customer_name FROM active ORDER BY id""",
    "active_by_region": """
        WITH eligible AS (
            SELECT c.region, c.id, a.id AS active_id
            FROM customers c LEFT JOIN active a ON c.id = a.id
            WHERE c.region IS NULL OR c.region = 'us-west'
        )
        SELECT min(id) AS first_id, count(*) AS total, count(active_id) AS active_count,
               sum(CASE WHEN active_id IS NULL THEN 0 ELSE id END) AS active_sum
        FROM eligible GROUP BY region ORDER BY first_id""",
    "running_totals": """
        SELECT id, row_number() OVER (PARTITION BY region ORDER BY id) AS position_in_region,
               sum(id) OVER (PARTITION BY region ORDER BY id
                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_id
        FROM customers WHERE customer_name IS NOT NULL ORDER BY id""",
    "unmatched": """
        SELECT c.id FROM customers c LEFT ANTI JOIN active a ON c.id = a.id
        WHERE c.customer_name IS NOT NULL ORDER BY c.id DESC LIMIT 3""",
    "nullable_measure": """
        WITH eligible AS (
            SELECT c.id, NULL AS discount FROM customers c
            JOIN active a ON c.id = a.id WHERE c.id > 1
        )
        SELECT count(*) AS matched, sum(id) AS total_id, sum(discount) AS discounts
        FROM eligible""",
    "regional_totals": """
        SELECT coalesce(region, 'unknown') AS territory, count(DISTINCT customer_name) AS names,
               sum(CAST(id AS DECIMAL(10,2))) AS amount
        FROM customers GROUP BY region HAVING count(*) >= 2 ORDER BY territory""",
    "monthly_totals": """
        WITH events AS (
            SELECT date_add(DATE '2026-01-27', id) AS event_date, id FROM customers
        )
        SELECT year(event_date) AS yr, month(event_date) AS mo, count(*) AS n, sum(id) AS total
        FROM events GROUP BY year(event_date), month(event_date) ORDER BY yr, mo""",
    "ranked_customers": """
        WITH ranked AS (
            SELECT id, dense_rank() OVER (
                PARTITION BY region ORDER BY customer_name ASC NULLS LAST
            ) AS r FROM customers
        )
        SELECT id, r FROM ranked WHERE r <= 2 ORDER BY id""",
    "cleaned_names": """
        SELECT id, upper(coalesce(customer_name, 'unknown')) AS name, nullif(id, 2) AS code
        FROM customers WHERE region IS NULL OR region IN ('us-east', 'us-west') ORDER BY id""",
    "all_ids": """
        SELECT id FROM customers WHERE id <= 4
        UNION ALL SELECT id FROM active ORDER BY id""",
    "empty_rollup": """
        SELECT count(*) AS n, sum(id) AS total FROM customers
        WHERE region = 'us-west' AND customer_name = 'absent'""",
}


def main():
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[1]")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        tables = {"customers": CUSTOMERS.strip(), "active": ACTIVE.strip()}
        cases = []
        for ansi in (False, True):
            spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            for table, sql in tables.items():
                spark.sql(sql).createOrReplaceTempView(table)
            for name, query in QUERIES.items():
                sql = " ".join(query.split())
                frame = spark.sql(sql)
                rows = [[str(x) if x is not None else None for x in row]
                        for row in frame.collect()]
                schema = [{"name": field.name, "type": field.dataType.jsonValue()}
                          for field in frame.schema]
                cases.append(dict(id=name, ansi=ansi, sql=sql, schema=schema, rows=rows))
        output = dict(spark_version=spark.version, timezone="UTC", tables=tables, cases=cases)
        path = Path(__file__).resolve().parent / "references" / "4.2.0" / "registered-queries.json"
        path.write_text(json.dumps(output, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
