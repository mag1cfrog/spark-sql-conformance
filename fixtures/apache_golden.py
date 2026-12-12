"""Decode the reviewed Spark 4.2.0 SQLQueryTestSuite output format."""

import base64
import json
import re

TYPE_NAMES = {"tinyint": "byte", "smallint": "short", "int": "integer", "bigint": "long"}
# Column names are unescaped Spark expressions and can contain arbitrary
# punctuation. Recognize a type only when it ends at a column boundary.
TYPE = re.compile(
    r":(?:(boolean|tinyint|smallint|int|bigint|float|double|void|string(?: collate \w+)?|"
    r"binary|date|timestamp(?:_ntz)?|time\(\d+\)|variant|decimal\(\d+,\d+\)|"
    r"interval(?: (?:year|month|day|hour|minute|second)(?: to (?:month|hour|minute|second))?)?)"
    r"(?=,|\Z)|(array|map|struct)<)"
)


def columns(schema):
    if not schema.startswith("struct<") or not schema.endswith(">"):
        raise ValueError("expected a struct schema")
    fields = schema[7:-1]
    start = 0
    while start < len(fields):
        for match in TYPE.finditer(fields, start):
            end = match.end()
            if match[2]:
                depth = 1
                while depth and end < len(fields):
                    depth += (fields[end] == "<") - (fields[end] == ">")
                    end += 1
                if depth or (end < len(fields) and fields[end] != ","):
                    continue
            name = fields[start:match.start()]
            typ = fields[match.start() + 1:end]
            yield {"name": name, "type": TYPE_NAMES.get(typ, typ)}
            start = end + 1
            break
        else:
            raise ValueError(f"unsupported schema {schema!r}")


def scalar(cell, typ):
    if cell == "NULL":
        return None
    if typ == "void":
        raise ValueError("expected NULL for a void column")
    if typ in ("array<int>", "array<timestamp>"):
        if not cell.startswith("[") or not cell.endswith("]"):
            raise ValueError(f"invalid {typ} value")
        items = []
        elements = cell[1:-1].split(",") if cell != "[]" else ()
        for item in elements:
            if item == "null":
                items.append(None)
            elif typ == "array<int>" and re.fullmatch(r"-?\d+", item):
                items.append(int(item))
            elif typ == "array<timestamp>" and re.fullmatch(
                r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d{1,6})?", item
            ):
                items.append(scalar(item, "timestamp"))
            else:
                raise ValueError(f"invalid {typ} element {item!r}")
        return json.dumps(items, separators=(",", ":"))
    if typ == "timestamp" and "." in cell:
        whole, fraction = cell.rsplit(".", 1)
        return whole + "." + fraction.ljust(6, "0") if fraction.strip("0") else whole
    if typ == "binary":
        if "\ufffd" in cell:
            raise ValueError("cannot recover the original binary value from replacement characters")
        return base64.b64encode(cell.encode("utf-8")).decode("ascii")
    return cell


# The plain text format loses the distinction between zero rows and one
# empty string. These four constant expressions return one empty string.
EMPTY_STRINGS = {"random.sql#67", "random.sql#68", "regexp-functions.sql#7", "regexp-functions.sql#15"}
# Byte sequences whose golden text lost bytes through UTF-8 replacement
# or whitespace trimming. Reconstruct them from the input literal and
# check the lossy rendering against the golden before using the bytes.
BINARY_LITERALS = {
    3: base64.b64decode("abcd"), 4: base64.b64decode("abc="),
    16: b"  ", 21: bytes.fromhex("FF"), 29: bytes.fromhex("0abc"),
}


def answer(schema, output, case_id=None):
    if schema == "struct<>":
        exception, _, details = output.partition("\n")
        if exception == "java.lang.ArithmeticException" and details:
            return {"error": exception}
        if not exception.startswith("org.apache.spark.") or not details.startswith("{"):
            raise ValueError(f"missing Spark error condition for {exception}")
        condition = json.loads(details).get("errorClass")
        if not isinstance(condition, str) or not condition:
            raise ValueError("missing Spark error condition")
        return {"error": condition}

    fields = list(columns(schema))
    if not fields:
        raise ValueError("missing result columns")
    lines = output.split("\n") if output else []
    if len(fields) == 1:
        typ = fields[0]["type"]
        if typ == "binary" and case_id and case_id.startswith("try-string-functions.sql#"):
            raw = BINARY_LITERALS.get(int(case_id.split("#")[1]))
            if raw is not None:
                if raw.decode(errors="replace").rstrip(" ") != output:
                    raise ValueError("binary literal disagrees with the golden text")
                return {"result": {"schema": fields, "rows": [[base64.b64encode(raw).decode()]]}}
            # Every query in this file projects a scalar without a FROM clause.
            lines = [output]
        if not output and typ in ("string", "binary"):
            if not case_id:
                raise ValueError("cannot distinguish zero rows from a single empty value")
            if case_id in EMPTY_STRINGS:
                lines = [""]
        # Spark's golden writer strips the final LF produced by to_xml.
        if case_id and case_id.startswith("xml-functions.sql#") and typ == "string" and output.startswith("<"):
            lines = [output + "\n"]
    rows = []
    for line in lines:
        cells = line.split("\t")
        if len(cells) != len(fields):
            raise ValueError("column count differs from golden row")
        row = [scalar(cell, col["type"]) for cell, col in zip(cells, fields, strict=True)]
        # SQL_KEYWORDS enumerates literal keyword names. NULL is a keyword
        # in this column even though the golden text has no string quotes.
        if case_id == "keywords.sql#1":
            row[0] = cells[0]
        rows.append(row)
    return {"result": {"schema": fields, "rows": rows}}
