"""Python adapter for spark-sql-conformance run. Requires Python 3.10+."""

import base64
from contextlib import ExitStack, contextmanager
import json
import os
import sys
import time


class SqlError(Exception):
    """A query failed with an optional Spark condition and planned types."""

    def __init__(self, message, *, condition=None, types=None):
        super().__init__(message)
        self.condition = condition
        self.types = types


class InputError(Exception):
    """The engine rejected a valid input during registration."""


class EngineError(Exception):
    """The engine failed outside SQL error handling. Discard the session."""


def _inputs(request, case):
    if "input_id" in case:
        import pyarrow as pa

        for table in request["arrow_inputs"][case["input_id"]]:
            data = base64.b64decode(table["ipc_base64"], validate=True)
            yield table["name"], pa.ipc.open_stream(data).read_all()
    else:
        yield from request["tables"].items()
        for view in case.get("views", ()):
            yield view["name"], view["sql"]


def _result(value):
    if isinstance(value, dict):
        return value
    import pyarrow as pa
    import pyarrow.compute as pc

    if isinstance(value, pa.RecordBatch):
        value = pa.Table.from_batches([value])
    if not isinstance(value, pa.Table):
        raise TypeError("execute must return a result dict, PyArrow Table or RecordBatch")
    for column in value.columns:
        if pa.types.is_time(column.type):
            # Spark permits exactly 24:00:00. Inspect ticks before Python
            # converts to a time of day and loses the day boundary.
            raw = column.cast(pa.int64() if pa.types.is_time64(column.type) else pa.int32())
            limit = 86400 * {"s": 1, "ms": 1000, "us": 10**6, "ns": 10**9}[column.type.unit]
            for tick in pc.min_max(raw).as_py().values():
                if tick is not None and not 0 <= tick <= limit:
                    raise EngineError(f"Out-of-range {column.type} value: {tick}")
    buf = pa.BufferOutputStream()
    with pa.ipc.new_stream(buf, value.schema) as stream:
        stream.write_table(value)
    return {"ipc_base64": base64.b64encode(buf.getvalue()).decode("ascii")}


def _query(execute, session, sql, sql_errors, timed):
    before = time.time_ns() // 1000
    try:
        result = execute(session, sql)
    except (EngineError, InputError):
        raise
    except (SqlError, *sql_errors) as exc:
        reply = {"error": str(exc) or type(exc).__name__}
        if isinstance(exc, SqlError):
            code = exc.condition
            if exc.types is not None:
                reply["types"] = exc.types
        else:
            code = getattr(exc, "getCondition", lambda: None)()
        if code is not None:
            reply["condition"] = code
        return reply
    after = time.time_ns() // 1000
    reply = {"result": _result(result)}
    if timed:
        reply["window_us"] = [before, after]
    return reply


@contextmanager
def _output():
    # This process serves one request. Keep fd 1 off the protocol pipe
    # through shutdown, including native stdio buffers and atexit hooks.
    with os.fdopen(os.dup(1), "w", encoding="utf-8") as wire:
        os.dup2(2, 1)
        sys.stdout.flush()
        yield wire


def run(connect, register, execute, *, sql_errors=(), close=None, pass_spark_version=False):
    """Read one CLI request and return observations in request order.

    Standard output stays redirected to stderr until the adapter exits.
    connect(ansi, timezone) opens a session. With pass_spark_version=True,
    connect also receives the reference version as the spark_version keyword.
    register(session, name, source)
    receives a SELECT string or a PyArrow table. execute(session, sql)
    returns a result dict or Arrow data. close(session) defaults to calling
    session.close() when available. Only declare engine SQL exceptions in
    sql_errors. Unexpected adapter exceptions cannot match Spark errors.
    """
    if not isinstance(sql_errors, tuple):
        sql_errors = (sql_errors,)
    stream = os.environ.get("SPARK_SQL_CONFORMANCE_STREAM") == "1"
    with _output() as wire, ExitStack() as cleanup:
        request = json.load(sys.stdin.buffer)
        connect_kwargs = {"spark_version": request["spark_version"]} if pass_spark_version else {}
        session = previous = blocked = None
        timed = request.get("suite") == "documented"

        if not stream:
            wire.write("[")
        for index, case in enumerate(request["cases"]):
            ansi = case["ansi"]
            key = ansi, case.get("input_id"), case.get("views", ())
            if previous != key:
                cleanup.close()
                previous, blocked = key, None
                session = connect(ansi, request["timezone"], **connect_kwargs)
                if close is not None:
                    cleanup.callback(close, session)
                elif hasattr(session, "close"):
                    cleanup.callback(session.close)
                if index == 0 and stream:
                    print('{"ready":true}', file=wire, flush=True)
                try:
                    for name, source in _inputs(request, case):
                        register(session, name, source)
                except EngineError as exc:
                    previous = None
                    blocked = {"engine_error": str(exc)}
                except (InputError, SqlError, *sql_errors) as exc:
                    blocked = {"input_error": str(exc)}
                except Exception as exc:
                    blocked = {"runner_error": f"register: {type(exc).__name__}: {exc}"}

            row = {"id": case["id"], "ansi": ansi}
            try:
                reply = blocked or _query(execute, session, case["sql"], sql_errors, timed)
                line = json.dumps({**row, **reply}, allow_nan=False)
            except InputError as exc:
                # Lazy engines may only inspect the input a query reads.
                line = json.dumps({**row, "input_error": str(exc)})
            except Exception as exc:
                previous = None
                kind = "engine_error" if isinstance(exc, EngineError) else "runner_error"
                line = json.dumps({**row, kind: f"{type(exc).__name__}: {exc}"})
            if stream:
                print(line, file=wire, flush=True)
            else:
                wire.write(("," if index else "") + line)
        if not stream:
            wire.write("]")
