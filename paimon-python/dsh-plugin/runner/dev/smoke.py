#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""End-to-end smoke test for ``paimon_runner.py``.

The test drives the runner exactly like the DSH Host does: spawn
``<python> -u runner/paimon_runner.py``, pipe one JSON request object on
stdin, close stdin, and read exactly one JSON envelope from stdout.

Usage (from anywhere):

    /tmp/venvtest/bin/python runner/dev/smoke.py
    PAIMON_RUNNER_PYTHON=/tmp/venvtest/bin/python runner/dev/smoke.py
    /tmp/venvtest/bin/python runner/dev/smoke.py --keep-warehouse

Requires a Python environment with ``pypaimon==2.1.0`` installed (pyarrow is
pulled in by pypaimon).  The warehouse is created under /tmp and removed on
success unless ``--keep-warehouse`` is passed.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import traceback

RUNNER = os.path.abspath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "paimon_runner.py")
)
PYTHON = os.environ.get("PAIMON_RUNNER_PYTHON") or sys.executable
KEEP = "--keep-warehouse" in sys.argv[1:]

PASSED = []
FAILED = []


def check(name, condition, detail=""):
    if condition:
        PASSED.append(name)
        print("  ok   %s" % name)
        return True
    FAILED.append((name, detail))
    print("  FAIL %s  %s" % (name, detail))
    return False


def check_equal(name, actual, expected):
    return check(name, actual == expected, "expected %r, got %r" % (expected, actual))


def section(title):
    print("\n== %s" % title)


def run_raw(stdin_text):
    """Spawn the runner with raw stdin; return (returncode, stdout, stderr)."""
    process = subprocess.Popen(
        [PYTHON, "-u", RUNNER],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    stdout, stderr = process.communicate(stdin_text, timeout=180)
    return process.returncode, stdout, stderr


def invoke(expect_ok=True, **request):
    """Invoke one op and return the result dict (or the error dict)."""
    if "op" not in request:
        raise AssertionError("invoke() needs an op")
    payload = json.dumps(request)
    started = time.time()
    returncode, stdout, stderr = run_raw(payload)
    elapsed_ms = int((time.time() - started) * 1000)
    lines = [line for line in stdout.splitlines() if line.strip()]
    if returncode != 0:
        raise AssertionError(
            "runner exited %d for op %r\nstdout=%r\nstderr=%s"
            % (returncode, request["op"], stdout, stderr)
        )
    if len(lines) != 1:
        raise AssertionError(
            "expected exactly one stdout line, got %d for op %r:\n%s\nstderr=%s"
            % (len(lines), request["op"], stdout, stderr)
        )
    try:
        envelope = json.loads(lines[0])
    except ValueError as exc:
        raise AssertionError("stdout is not one JSON object: %s\n%r" % (exc, lines[0]))
    if not isinstance(envelope, dict) or "ok" not in envelope or "env" not in envelope:
        raise AssertionError("envelope is missing ok/env: %r" % (envelope,))
    env = envelope["env"]
    if not isinstance(env, dict) or "python" not in env or "pypaimon" not in env:
        raise AssertionError("envelope.env is incomplete: %r" % (env,))
    if expect_ok:
        if envelope["ok"] is not True:
            raise AssertionError(
                "op %r failed: %r (stderr=%s)"
                % (request["op"], envelope.get("error"), stderr)
            )
        return envelope["result"]
    if envelope["ok"] is not False:
        raise AssertionError(
            "op %r unexpectedly succeeded: %r" % (request["op"], envelope.get("result"))
        )
    return envelope["error"]


def expect_error(name, error_type, **request):
    error = invoke(expect_ok=False, **request)
    check_equal(name, error.get("type"), error_type)
    return error


def sorted_rows(rows, key):
    return sorted(rows, key=lambda row: row.get(key))


def main():
    print("runner : %s" % RUNNER)
    print("python : %s" % PYTHON)
    version_probe = subprocess.run(
        [PYTHON, "-c", "import pypaimon, pyarrow; print(pyarrow.__version__)"],
        capture_output=True,
        text=True,
    )
    if version_probe.returncode != 0:
        print("FAIL: test interpreter cannot import pypaimon/pyarrow:\n%s" % version_probe.stderr)
        return 2
    print("pyarrow: %s" % version_probe.stdout.strip())

    warehouse_root = tempfile.mkdtemp(prefix="paimon-runner-smoke-", dir="/tmp")
    warehouse = os.path.join(warehouse_root, "warehouse")
    os.makedirs(warehouse)
    print("warehouse: %s" % warehouse)
    base = {"warehouse": warehouse}

    try:
        run_suite(base)
    finally:
        if FAILED:
            print("\nwarehouse kept for inspection: %s" % warehouse_root)
        elif KEEP:
            print("\nwarehouse kept (--keep-warehouse): %s" % warehouse_root)
        else:
            shutil.rmtree(warehouse_root, ignore_errors=True)

    print("\n%d checks passed, %d failed" % (len(PASSED), len(FAILED)))
    if FAILED:
        for name, detail in FAILED:
            print("  FAILED: %s  %s" % (name, detail))
        return 1
    print("ALL GREEN")
    return 0


def run_suite(base):
    # ------------------------------------------------------------------ env
    section("protocol / env")
    version_probe = subprocess.run(
        [PYTHON, "-c", "import importlib.metadata; print(importlib.metadata.version('pypaimon'))"],
        capture_output=True,
        text=True,
    )
    expected_pypaimon = version_probe.stdout.strip()
    env = invoke(op="env")
    check_equal("env.python", env.get("python"), "%d.%d.%d" % sys.version_info[:3])
    check_equal("env.pypaimon", env.get("pypaimon"), expected_pypaimon)
    check("env.pyarrow", bool(env.get("pyarrow")), repr(env.get("pyarrow")))
    check("env.pandas", "pandas" in env)
    check("env.platform", bool(env.get("platform")), repr(env.get("platform")))

    returncode, stdout, _stderr = run_raw("not json")
    check_equal("invalid stdin -> exit 0", returncode, 0)
    check_equal("invalid stdin -> one line", len(stdout.strip().splitlines()), 1)
    invalid = json.loads(stdout)
    check_equal("invalid stdin -> ValidationError", invalid["error"]["type"], "ValidationError")

    empty_rc, empty_out, _ = run_raw("")
    check_equal("empty stdin -> exit 0", empty_rc, 0)
    check_equal(
        "empty stdin -> ValidationError",
        json.loads(empty_out)["error"]["type"],
        "ValidationError",
    )
    expect_error("unknown op -> ValidationError", "ValidationError", op="nope", **base)
    expect_error(
        "missing warehouse -> ValidationError", "ValidationError", op="list_databases"
    )
    expect_error(
        "read missing identifier -> ValidationError",
        "ValidationError",
        op="read",
        identifier="nodot",
        **base
    )

    # -------------------------------------------------------------- databases
    section("databases")
    expect_error(
        "list_databases on empty warehouse",
        "ValidationError",
        op="list_databases",
        warehouse="",
    )
    created = invoke(op="create_database", database="demo", **base)
    check_equal("create_database.created", created.get("created"), True)
    again = invoke(op="create_database", database="demo", ignoreIfExists=True, **base)
    check_equal("create_database ignoreIfExists created", again.get("created"), False)
    expect_error(
        "create_database duplicate -> PaimonError",
        "PaimonError",
        op="create_database",
        database="demo",
        **base
    )
    databases = invoke(op="list_databases", **base)
    check("list_databases has demo", "demo" in databases["databases"], repr(databases))

    # ---------------------------------------------------------- append table
    section("append table")
    append_columns = [
        {"name": "id", "type": "BIGINT", "nullable": False},
        {"name": "name", "type": "STRING"},
        {"name": "score", "type": "INT"},
    ]
    created = invoke(
        op="create_table",
        identifier="demo.append_t",
        columns=append_columns,
        options={"bucket": "1"},
        ignoreIfExists=True,
        **base
    )
    check_equal("create_table append.created", created.get("created"), True)
    info = invoke(op="get_table", identifier="demo.append_t", **base)
    check_equal("get_table append.mode", info.get("mode"), "append")
    check_equal("get_table append.bucket", info.get("bucket"), 1)
    check_equal("get_table append.primaryKeys", info.get("primaryKeys"), [])
    check_equal("get_table append.snapshotCount", info.get("snapshotCount"), 0)
    check_equal("get_table append.latestSnapshotId", info.get("latestSnapshotId"), None)
    check_equal(
        "get_table append.columns",
        [(c["name"], c["type"], c["nullable"]) for c in info.get("columns", [])],
        [("id", "BIGINT", False), ("name", "STRING", True), ("score", "INT", True)],
    )
    tables = invoke(op="list_tables", database="demo", **base)
    check(
        "list_tables has demo.append_t",
        {"name": "append_t", "identifier": "demo.append_t"} in tables["tables"],
        repr(tables),
    )

    append_rows = [
        {"id": 1, "name": "alpha", "score": 10},
        {"id": 2, "name": "beta", "score": 20},
        {"id": 3, "name": "gamma", "score": 30},
    ]
    written = invoke(
        op="write", identifier="demo.append_t", rows=append_rows, mode="append", **base
    )
    check_equal("write append.rowCount", written.get("rowCount"), 3)
    check_equal("write append.mode", written.get("mode"), "append")
    first_snapshot = written.get("snapshotId")
    check("write append.snapshotId", isinstance(first_snapshot, int), repr(first_snapshot))

    all_rows = invoke(op="read", identifier="demo.append_t", **base)
    check_equal("read append.rowCount", all_rows.get("rowCount"), 3)
    check_equal("read append.truncated", all_rows.get("truncated"), False)
    check_equal("read append.snapshotId", all_rows.get("snapshotId"), first_snapshot)
    check_equal(
        "read append.columns",
        [(c["name"], c["type"]) for c in all_rows.get("columns", [])],
        [("id", "BIGINT"), ("name", "STRING"), ("score", "INT")],
    )
    check_equal(
        "read append.rows",
        sorted_rows(all_rows.get("rows"), "id"),
        append_rows,
    )

    filtered = invoke(
        op="read",
        identifier="demo.append_t",
        projection=["id", "name"],
        filter={"op": "gte", "field": "score", "value": 20},
        **base
    )
    check_equal("read pushdown filter rowCount", filtered.get("rowCount"), 2)
    check_equal(
        "read pushdown filter rows",
        sorted_rows(filtered.get("rows"), "id"),
        [{"id": 2, "name": "beta"}, {"id": 3, "name": "gamma"}],
    )
    check(
        "read pushdown filter not post-filtered",
        filtered.get("postFiltered") is not True,
        repr(filtered.get("postFiltered")),
    )
    check_equal(
        "read pushdown filter columns",
        [c["name"] for c in filtered.get("columns", [])],
        ["id", "name"],
    )

    limited = invoke(op="read", identifier="demo.append_t", limit=1, **base)
    check_equal("read limit rowCount", limited.get("rowCount"), 1)
    check_equal("read limit truncated", limited.get("truncated"), True)

    exact = invoke(op="read", identifier="demo.append_t", limit=3, **base)
    check_equal("read limit=rows rowCount", exact.get("rowCount"), 3)
    check_equal("read limit=rows truncated", exact.get("truncated"), False)

    post = invoke(
        op="read",
        identifier="demo.append_t",
        filter={
            "op": "not",
            "children": [{"op": "eq", "field": "id", "value": 1}],
        },
        **base
    )
    check_equal("read not postFiltered flag", post.get("postFiltered"), True)
    check_equal(
        "read not rows",
        sorted([row["id"] for row in post.get("rows", [])]),
        [2, 3],
    )

    in_rows = invoke(
        op="read",
        identifier="demo.append_t",
        filter={"op": "in", "field": "id", "values": [1, 3]},
        **base
    )
    check_equal("read in rowCount", in_rows.get("rowCount"), 2)

    starts = invoke(
        op="read",
        identifier="demo.append_t",
        filter={"op": "startsWith", "field": "name", "value": "ga"},
        **base
    )
    check_equal(
        "read startsWith rows", [row["id"] for row in starts.get("rows", [])], [3]
    )

    nulls = invoke(
        op="read",
        identifier="demo.append_t",
        filter={"op": "isNull", "field": "name"},
        **base
    )
    check_equal("read isNull rowCount", nulls.get("rowCount"), 0)

    conj = invoke(
        op="read",
        identifier="demo.append_t",
        filter={
            "op": "and",
            "children": [
                {"op": "gt", "field": "score", "value": 10},
                {"op": "lt", "field": "score", "value": 30},
            ],
        },
        **base
    )
    check_equal("read and-filter rowCount", conj.get("rowCount"), 1)

    disj = invoke(
        op="read",
        identifier="demo.append_t",
        filter={
            "op": "or",
            "children": [
                {"op": "eq", "field": "id", "value": 1},
                {"op": "eq", "field": "id", "value": 3},
            ],
        },
        **base
    )
    check_equal("read or-filter rowCount", disj.get("rowCount"), 2)

    expect_error(
        "read bad filter field -> ValidationError",
        "ValidationError",
        op="read",
        identifier="demo.append_t",
        filter={"op": "eq", "field": "nope", "value": 1},
        **base
    )
    expect_error(
        "read bad filter op -> ValidationError",
        "ValidationError",
        op="read",
        identifier="demo.append_t",
        filter={"op": "like", "field": "name", "value": "a%"},
        **base
    )
    expect_error(
        "read bad projection -> ValidationError",
        "ValidationError",
        op="read",
        identifier="demo.append_t",
        projection=["nope"],
        **base
    )

    # snapshots / time travel
    snapshots = invoke(op="list_snapshots", identifier="demo.append_t", **base)
    check_equal("list_snapshots count", len(snapshots.get("snapshots", [])), 1)
    check_equal(
        "list_snapshots entry",
        snapshots["snapshots"][0].get("id"),
        first_snapshot,
    )
    check(
        "list_snapshots commitKind",
        snapshots["snapshots"][0].get("commitKind") in ("APPEND", "OVERWRITE"),
        repr(snapshots["snapshots"][0]),
    )
    check(
        "list_snapshots commitUser",
        bool(snapshots["snapshots"][0].get("commitUser")),
        repr(snapshots["snapshots"][0]),
    )
    check(
        "list_snapshots timeMillis",
        isinstance(snapshots["snapshots"][0].get("timeMillis"), int),
        repr(snapshots["snapshots"][0]),
    )
    history = invoke(
        op="read", identifier="demo.append_t", snapshot=first_snapshot, **base
    )
    check_equal("read snapshot rowCount", history.get("rowCount"), 3)
    expect_error(
        "read unknown snapshot -> PaimonError",
        "PaimonError",
        op="read",
        identifier="demo.append_t",
        snapshot=99999,
        **base
    )

    # overwrite whole append table
    written = invoke(
        op="write",
        identifier="demo.append_t",
        rows=[{"id": 9, "name": "zeta", "score": 90}],
        mode="overwrite",
        **base
    )
    check_equal("overwrite append.rowCount", written.get("rowCount"), 1)
    after_overwrite = invoke(op="read", identifier="demo.append_t", **base)
    check_equal("overwrite append.read.rowCount", after_overwrite.get("rowCount"), 1)
    check_equal(
        "overwrite append.read.rows",
        after_overwrite.get("rows"),
        [{"id": 9, "name": "zeta", "score": 90}],
    )

    # ---------------------------------------------------------- primary keys
    section("primary-key table")
    pk_columns = [
        {"name": "id", "type": "BIGINT", "nullable": False},
        {"name": "name", "type": "STRING"},
        {"name": "score", "type": "INT"},
    ]
    invoke(
        op="create_table",
        identifier="demo.pk_t",
        columns=pk_columns,
        primaryKeys=["id"],
        options={"bucket": "1"},
        **base
    )
    pk_info = invoke(op="get_table", identifier="demo.pk_t", **base)
    check_equal("get_table pk.mode", pk_info.get("mode"), "primary-key")
    check_equal("get_table pk.primaryKeys", pk_info.get("primaryKeys"), ["id"])

    invoke(
        op="write",
        identifier="demo.pk_t",
        rows=[
            {"id": 1, "name": "one", "score": 11},
            {"id": 2, "name": "two", "score": 22},
        ],
        mode="append",
        **base
    )
    pk_rows = invoke(op="read", identifier="demo.pk_t", **base)
    check_equal("pk insert rowCount", pk_rows.get("rowCount"), 2)

    upsert = invoke(
        op="write",
        identifier="demo.pk_t",
        rows=[{"id": 2, "name": "two-updated", "score": 222}],
        mode="append",
        **base
    )
    check_equal("pk upsert.rowCount", upsert.get("rowCount"), 1)
    pk_rows = invoke(op="read", identifier="demo.pk_t", **base)
    check_equal(
        "pk upsert merged rows",
        sorted_rows(pk_rows.get("rows"), "id"),
        [
            {"id": 1, "name": "one", "score": 11},
            {"id": 2, "name": "two-updated", "score": 222},
        ],
    )
    check_equal("pk upsert still 2 rows", pk_rows.get("rowCount"), 2)

    deleted = invoke(op="delete", identifier="demo.pk_t", keys=[{"id": 1}], **base)
    check_equal("delete by keys.rowCount", deleted.get("rowCount"), 1)
    check("delete by keys.snapshotId", isinstance(deleted.get("snapshotId"), int), repr(deleted))
    pk_rows = invoke(op="read", identifier="demo.pk_t", **base)
    check_equal(
        "delete by keys read rows",
        pk_rows.get("rows"),
        [{"id": 2, "name": "two-updated", "score": 222}],
    )

    deleted = invoke(
        op="delete",
        identifier="demo.pk_t",
        filter={"op": "eq", "field": "id", "value": 2},
        **base
    )
    check_equal("delete by filter.rowCount", deleted.get("rowCount"), 1)
    pk_rows = invoke(op="read", identifier="demo.pk_t", **base)
    check_equal("delete by filter read rowCount", pk_rows.get("rowCount"), 0)

    noop = invoke(op="delete", identifier="demo.pk_t", keys=[{"id": 1}], **base)
    check_equal("delete absent key.rowCount", noop.get("rowCount"), 0)

    expect_error(
        "delete on append table -> UnsupportedError",
        "UnsupportedError",
        op="delete",
        identifier="demo.append_t",
        keys=[{"id": 9}],
        **base
    )
    expect_error(
        "delete missing key column -> ValidationError",
        "ValidationError",
        op="delete",
        identifier="demo.pk_t",
        keys=[{"name": "x"}],
        **base
    )
    expect_error(
        "delete with keys and filter -> ValidationError",
        "ValidationError",
        op="delete",
        identifier="demo.pk_t",
        keys=[{"id": 1}],
        filter={"op": "eq", "field": "id", "value": 1},
        **base
    )
    expect_error(
        "delete without keys or filter -> ValidationError",
        "ValidationError",
        op="delete",
        identifier="demo.pk_t",
        **base
    )

    # primary key with an explicit rowkind.field option: efficient tombstone path
    section("primary-key table with rowkind.field")
    invoke(
        op="create_table",
        identifier="demo.pk_rowkind",
        columns=[
            {"name": "id", "type": "BIGINT", "nullable": False},
            {"name": "name", "type": "STRING"},
            {"name": "op", "type": "STRING"},
        ],
        primaryKeys=["id"],
        options={"bucket": "1", "rowkind.field": "op"},
        **base
    )
    invoke(
        op="write",
        identifier="demo.pk_rowkind",
        rows=[
            {"id": 1, "name": "a", "op": "+I"},
            {"id": 2, "name": "b", "op": "+I"},
        ],
        mode="append",
        **base
    )
    deleted = invoke(
        op="delete", identifier="demo.pk_rowkind", keys=[{"id": 1}], **base
    )
    check_equal("rowkind delete.rowCount", deleted.get("rowCount"), 1)
    rows = invoke(op="read", identifier="demo.pk_rowkind", **base)
    check_equal(
        "rowkind delete read rows",
        sorted_rows(rows.get("rows"), "id"),
        [{"id": 2, "name": "b", "op": "+I"}],
    )

    # ------------------------------------------------------- partitioned
    section("partitioned append table")
    invoke(
        op="create_table",
        identifier="demo.part_t",
        columns=[
            {"name": "dt", "type": "STRING", "nullable": False},
            {"name": "id", "type": "BIGINT", "nullable": False},
            {"name": "v", "type": "INT"},
        ],
        partitionKeys=["dt"],
        options={"bucket": "1"},
        **base
    )
    part_info = invoke(op="get_table", identifier="demo.part_t", **base)
    check_equal("partitioned.partitionKeys", part_info.get("partitionKeys"), ["dt"])
    invoke(
        op="write",
        identifier="demo.part_t",
        rows=[
            {"dt": "2024-01-01", "id": 1, "v": 10},
            {"dt": "2024-01-01", "id": 2, "v": 20},
            {"dt": "2024-01-02", "id": 3, "v": 30},
        ],
        mode="append",
        **base
    )
    invoke(
        op="write",
        identifier="demo.part_t",
        rows=[{"dt": "2024-01-01", "id": 7, "v": 70}],
        mode="overwrite",
        overwritePartition={"dt": "2024-01-01"},
        **base
    )
    rows = invoke(op="read", identifier="demo.part_t", **base)
    check_equal(
        "partition overwrite keeps other partitions",
        sorted_rows(rows.get("rows"), "id"),
        [
            {"dt": "2024-01-02", "id": 3, "v": 30},
            {"dt": "2024-01-01", "id": 7, "v": 70},
        ],
    )
    invoke(
        op="write",
        identifier="demo.part_t",
        rows=[{"dt": "2024-02-01", "id": 5, "v": 50}],
        mode="overwrite",
        **base
    )
    rows = invoke(op="read", identifier="demo.part_t", **base)
    check_equal(
        "whole overwrite partitioned",
        rows.get("rows"),
        [{"dt": "2024-02-01", "id": 5, "v": 50}],
    )
    expect_error(
        "overwritePartition on append table needs partition keys",
        "ValidationError",
        op="write",
        identifier="demo.append_t",
        rows=[{"id": 1}],
        mode="overwrite",
        overwritePartition={"dt": "2024-01-01"},
        **base
    )
    # empty partition overwrite / empty whole overwrite clear data
    invoke(
        op="write",
        identifier="demo.part_t",
        rows=[],
        mode="overwrite",
        overwritePartition={"dt": "2024-02-01"},
        **base
    )
    rows = invoke(op="read", identifier="demo.part_t", **base)
    check_equal("empty partition overwrite clears partition", rows.get("rowCount"), 0)
    invoke(op="write", identifier="demo.part_t", rows=[], mode="overwrite", **base)
    rows = invoke(op="read", identifier="demo.part_t", **base)
    check_equal("empty overwrite clears table", rows.get("rowCount"), 0)

    # ------------------------------------------------- partitioned PK table
    section("partitioned primary-key table")
    invoke(
        op="create_table",
        identifier="demo.part_pk",
        columns=[
            {"name": "dt", "type": "STRING", "nullable": False},
            {"name": "id", "type": "BIGINT", "nullable": False},
            {"name": "v", "type": "INT"},
        ],
        partitionKeys=["dt"],
        primaryKeys=["dt", "id"],
        options={"bucket": "1"},
        **base
    )
    invoke(
        op="write",
        identifier="demo.part_pk",
        rows=[
            {"dt": "2024-01-01", "id": 1, "v": 10},
            {"dt": "2024-01-01", "id": 2, "v": 20},
            {"dt": "2024-01-02", "id": 3, "v": 30},
        ],
        mode="append",
        **base
    )
    deleted = invoke(
        op="delete",
        identifier="demo.part_pk",
        keys=[{"dt": "2024-01-01", "id": 1}],
        **base
    )
    check_equal("partitioned pk delete rowCount", deleted.get("rowCount"), 1)
    rows = invoke(op="read", identifier="demo.part_pk", **base)
    check_equal(
        "partitioned pk delete keeps other rows",
        sorted_rows(rows.get("rows"), "id"),
        [
            {"dt": "2024-01-01", "id": 2, "v": 20},
            {"dt": "2024-01-02", "id": 3, "v": 30},
        ],
    )
    expect_error(
        "partition overwrite on unpartitioned table -> ValidationError",
        "ValidationError",
        op="write",
        identifier="demo.pk_t",
        rows=[{"id": 5}],
        mode="overwrite",
        overwritePartition={"dt": "2024-01-01"},
        **base
    )
    expect_error(
        "partition overwrite unknown partition key -> ValidationError",
        "ValidationError",
        op="write",
        identifier="demo.part_t",
        rows=[{"dt": "2024-01-01", "id": 5, "v": 50}],
        mode="overwrite",
        overwritePartition={"dt": "2024-01-01", "other": "x"},
        **base
    )
    expect_error(
        "partition overwrite row mismatch -> ValidationError",
        "ValidationError",
        op="write",
        identifier="demo.part_t",
        rows=[{"dt": "2024-02-02", "id": 5, "v": 50}],
        mode="overwrite",
        overwritePartition={"dt": "2024-01-01"},
        **base
    )
    # rows may omit the partition column: it is filled from overwritePartition
    invoke(
        op="write",
        identifier="demo.part_t",
        rows=[{"id": 6, "v": 60}],
        mode="overwrite",
        overwritePartition={"dt": "2024-03-03"},
        **base
    )
    rows = invoke(
        op="read",
        identifier="demo.part_t",
        filter={"op": "eq", "field": "dt", "value": "2024-03-03"},
        **base
    )
    check_equal(
        "partition overwrite fills partition columns",
        rows.get("rows"),
        [{"dt": "2024-03-03", "id": 6, "v": 60}],
    )

    # ------------------------------------------------------ data evolution
    section("data-evolution table")
    invoke(
        op="create_table",
        identifier="demo.evo_t",
        columns=[
            {"name": "id", "type": "BIGINT", "nullable": False},
            {"name": "name", "type": "STRING"},
        ],
        options={
            "bucket": "-1",
            "row-tracking.enabled": "true",
            "data-evolution.enabled": "true",
        },
        **base
    )
    evo_info = invoke(op="get_table", identifier="demo.evo_t", **base)
    check_equal("get_table data-evolution.mode", evo_info.get("mode"), "data-evolution")
    check_equal("get_table data-evolution.bucket", evo_info.get("bucket"), -1)
    invoke(
        op="write",
        identifier="demo.evo_t",
        rows=[{"id": 1, "name": "x"}, {"id": 2, "name": "y"}],
        mode="append",
        **base
    )
    evo_rows = invoke(op="read", identifier="demo.evo_t", **base)
    check_equal(
        "read data-evolution rows",
        sorted_rows(evo_rows.get("rows"), "id"),
        [{"id": 1, "name": "x"}, {"id": 2, "name": "y"}],
    )
    expect_error(
        "delete on data-evolution table -> UnsupportedError",
        "UnsupportedError",
        op="delete",
        identifier="demo.evo_t",
        keys=[{"id": 1}],
        **base
    )

    # --------------------------------------------------------- typed table
    section("typed table (row value encoding)")
    invoke(
        op="create_table",
        identifier="demo.typed_t",
        columns=[
            {"name": "id", "type": "BIGINT", "nullable": False},
            {"name": "day", "type": "DATE"},
            {"name": "ts", "type": "TIMESTAMP(3)"},
            {"name": "amount", "type": "DECIMAL(10,2)"},
            {"name": "payload", "type": "BYTES"},
            {"name": "tags", "type": "ARRAY<INT>"},
            {"name": "attrs", "type": "MAP<STRING, BIGINT>"},
            {"name": "nested", "type": "ROW<x INT, y STRING>"},
        ],
        options={"bucket": "1"},
        **base
    )
    typed_info = invoke(op="get_table", identifier="demo.typed_t", **base)
    check_equal(
        "typed columns",
        [(c["name"], c["type"]) for c in typed_info.get("columns", [])],
        [
            ("id", "BIGINT"),
            ("day", "DATE"),
            ("ts", "TIMESTAMP(3)"),
            ("amount", "DECIMAL(10,2)"),
            ("payload", "BYTES"),
            ("tags", "ARRAY<INT>"),
            ("attrs", "MAP<STRING, BIGINT>"),
            ("nested", "ROW<x: INT, y: STRING>"),
        ],
    )
    import base64 as base64_module

    typed_row = {
        "id": 1,
        "day": "2024-01-02",
        "ts": "2024-01-02 03:04:05.123000",
        "amount": "12.34",
        "payload": base64_module.b64encode(b"\x00\x01hi").decode("ascii"),
        "tags": [1, 2, None],
        "attrs": {"k": 5, "z": 9},
        "nested": {"x": 7, "y": "n"},
    }
    invoke(op="write", identifier="demo.typed_t", rows=[typed_row], mode="append", **base)
    typed_rows = invoke(op="read", identifier="demo.typed_t", **base)
    check_equal("typed rowCount", typed_rows.get("rowCount"), 1)
    got = typed_rows.get("rows")[0]
    check_equal("typed day", got.get("day"), "2024-01-02")
    check_equal("typed ts", got.get("ts"), "2024-01-02 03:04:05.123000")
    check_equal("typed amount", got.get("amount"), "12.34")
    check_equal("typed payload", got.get("payload"), typed_row["payload"])
    check_equal("typed tags", got.get("tags"), [1, 2, None])
    check_equal("typed attrs", got.get("attrs"), {"k": 5, "z": 9})
    check_equal("typed nested", got.get("nested"), {"x": 7, "y": "n"})
    date_filter = invoke(
        op="read",
        identifier="demo.typed_t",
        filter={"op": "gte", "field": "day", "value": "2024-01-01"},
        **base
    )
    check_equal("typed date filter rowCount", date_filter.get("rowCount"), 1)
    expect_error(
        "typed bad date literal -> ValidationError",
        "ValidationError",
        op="write",
        identifier="demo.typed_t",
        rows=[{"id": 2, "day": "not-a-date"}],
        mode="append",
        **base
    )
    expect_error(
        "typed unknown column -> ValidationError",
        "ValidationError",
        op="write",
        identifier="demo.typed_t",
        rows=[{"id": 2, "nope": 1}],
        mode="append",
        **base
    )
    expect_error(
        "unsupported composite type -> UnsupportedError",
        "UnsupportedError",
        op="create_table",
        identifier="demo.invalid_type",
        columns=[
            {"name": "id", "type": "BIGINT"},
            {"name": "weird", "type": "ARRAY<TIMESTAMP<x>>"},
        ],
        **base
    )

    # ------------------------------------------------------ createIfMissing
    section("write createIfMissing")
    inferred = invoke(
        op="write",
        identifier="demo.inferred_t",
        rows=[
            {"id": 1, "label": "x", "score": 1.5},
            {"id": 2, "label": "y", "score": 2.5},
        ],
        mode="append",
        createIfMissing=True,
        createOptions={"primaryKeys": ["id"], "bucket": "1"},
        **base
    )
    check_equal("createIfMissing rowCount", inferred.get("rowCount"), 2)
    inferred_info = invoke(op="get_table", identifier="demo.inferred_t", **base)
    check_equal("createIfMissing mode", inferred_info.get("mode"), "primary-key")
    check_equal(
        "createIfMissing inferred columns",
        [(c["name"], c["type"]) for c in inferred_info.get("columns", [])],
        [("id", "BIGINT"), ("label", "STRING"), ("score", "DOUBLE")],
    )
    expect_error(
        "write missing table -> PaimonError",
        "PaimonError",
        op="write",
        identifier="demo.absent_t",
        rows=[{"id": 1}],
        mode="append",
        **base
    )
    expect_error(
        "write invalid mode -> ValidationError",
        "ValidationError",
        op="write",
        identifier="demo.inferred_t",
        rows=[],
        mode="merge",
        **base
    )

    # ------------------------------------------------- catalog/table errors
    section("catalog and table errors")
    expect_error(
        "get_table missing -> PaimonError",
        "PaimonError",
        op="get_table",
        identifier="demo.absent_t",
        **base
    )
    expect_error(
        "create_table without columns -> ValidationError",
        "ValidationError",
        op="create_table",
        identifier="demo.bad_t",
        columns=[],
        **base
    )
    expect_error(
        "create_table unknown primary key -> ValidationError",
        "ValidationError",
        op="create_table",
        identifier="demo.bad_t",
        columns=[{"name": "id", "type": "BIGINT"}],
        primaryKeys=["nope"],
        **base
    )
    expect_error(
        "create_table duplicate -> PaimonError",
        "PaimonError",
        op="create_table",
        identifier="demo.append_t",
        columns=[{"name": "id", "type": "BIGINT"}],
        **base
    )

    # ----------------------------------------------------------- alter table
    section("alter_table")
    invoke(
        op="create_table",
        identifier="demo.alter_t",
        columns=[
            {"name": "dt", "type": "STRING"},
            {"name": "id", "type": "BIGINT"},
            {"name": "amount", "type": "INT"},
            {"name": "note", "type": "STRING"},
        ],
        partitionKeys=["dt"],
        primaryKeys=["dt", "id"],
        options={"bucket": "1"},
        **base
    )
    invoke(
        op="write",
        identifier="demo.alter_t",
        rows=[{"dt": "2026-10-01", "id": 1, "amount": 7, "note": "n"}],
        **base
    )

    added = invoke(
        op="alter_table",
        identifier="demo.alter_t",
        changes=[
            {"action": "add_column", "name": "channel", "type": "STRING",
             "comment": "渠道", "after": "amount"}
        ],
        **base
    )
    check_equal(
        "alter add_column column order",
        [column["name"] for column in added["columns"]],
        ["dt", "id", "amount", "channel", "note"],
    )
    check_equal("alter add_column schemaId", added.get("schemaId"), 1)
    check_equal("alter add_column appliedChanges", added.get("appliedChanges"), 1)
    check_equal("alter add_column changeActions", added.get("changeActions"), ["add_column"])
    check_equal(
        "alter add_column comment",
        added["columns"][3]["comment"],
        "渠道",
    )
    rows = invoke(op="read", identifier="demo.alter_t", **base)
    check_equal("old rows read null for the new column", rows["rows"][0].get("channel"), None)

    renamed = invoke(
        op="alter_table",
        identifier="demo.alter_t",
        changes=[{"action": "renameColumn", "name": "note", "newName": "memo"}],
        **base
    )
    check(
        "alter accepts camelCase action names",
        any(column["name"] == "memo" for column in renamed["columns"]),
        repr(renamed.get("columns")),
    )

    edited = invoke(
        op="alter_table",
        identifier="demo.alter_t",
        changes=[
            {"action": "update_column_type", "name": "amount", "type": "BIGINT"},
            {"action": "update_column_comment", "name": "amount", "comment": "金额"},
            {"action": "update_table_comment", "comment": "smoke table"},
            {"action": "set_option", "key": "write-buffer-size", "value": "64 MB"},
        ],
        **base
    )
    check_equal("alter compound schemaId", edited.get("schemaId"), 3)
    check_equal("alter compound appliedChanges", edited.get("appliedChanges"), 4)
    check_equal(
        "alter update_column_type",
        edited["columns"][2]["type"],
        "BIGINT",
    )
    check_equal("alter update_column_comment", edited["columns"][2]["comment"], "金额")
    check_equal("alter set_option", edited["options"].get("write-buffer-size"), "64 MB")

    dropped = invoke(
        op="alter_table",
        identifier="demo.alter_t",
        changes=[
            {"action": "drop_column", "name": "memo"},
            {"action": "remove_option", "key": "write-buffer-size"},
        ],
        **base
    )
    check(
        "alter drop_column",
        "memo" not in [column["name"] for column in dropped["columns"]],
        repr(dropped.get("columns")),
    )
    check_equal(
        "alter remove_option", dropped["options"].get("write-buffer-size"), None
    )

    expect_error(
        "alter unknown change -> ValidationError",
        "ValidationError",
        op="alter_table",
        identifier="demo.alter_t",
        changes=[{"action": "frobnicate"}],
        **base
    )
    expect_error(
        "alter without changes -> ValidationError",
        "ValidationError",
        op="alter_table",
        identifier="demo.alter_t",
        changes=[],
        **base
    )
    expect_error(
        "alter add_column without type -> ValidationError",
        "ValidationError",
        op="alter_table",
        identifier="demo.alter_t",
        changes=[{"action": "add_column", "name": "x"}],
        **base
    )
    expect_error(
        "alter add_column first+after -> ValidationError",
        "ValidationError",
        op="alter_table",
        identifier="demo.alter_t",
        changes=[{"action": "add_column", "name": "x", "type": "INT",
                  "first": True, "after": "id"}],
        **base
    )
    expect_error(
        "alter drop primary-key column -> ValidationError",
        "ValidationError",
        op="alter_table",
        identifier="demo.alter_t",
        changes=[{"action": "drop_column", "name": "id"}],
        **base
    )
    expect_error(
        "alter drop missing column -> ValidationError",
        "ValidationError",
        op="alter_table",
        identifier="demo.alter_t",
        changes=[{"action": "drop_column", "name": "nope"}],
        **base
    )
    expect_error(
        "alter missing table -> PaimonError",
        "PaimonError",
        op="alter_table",
        identifier="demo.absent_alter_t",
        changes=[{"action": "add_column", "name": "x", "type": "INT"}],
        **base
    )

    # ------------------------------------------------------------- truncate
    section("truncate")
    invoke(op="write", identifier="demo.append_t", rows=[{"id": 1, "name": "a"}], mode="append", **base)
    truncated = invoke(op="truncate", identifier="demo.append_t", **base)
    check("truncate.snapshotId", isinstance(truncated.get("snapshotId"), int), repr(truncated))
    rows = invoke(op="read", identifier="demo.append_t", **base)
    check_equal("truncate read rowCount", rows.get("rowCount"), 0)
    snapshots = invoke(op="list_snapshots", identifier="demo.append_t", limit=2, **base)
    check_equal("truncate snapshot commitKind", snapshots["snapshots"][0]["commitKind"], "OVERWRITE")

    # --------------------------------------------------------- drop / cascade
    section("drop")
    dropped = invoke(op="drop_table", identifier="demo.inferred_t", **base)
    check_equal("drop_table dropped", dropped.get("dropped"), True)
    again = invoke(
        op="drop_table", identifier="demo.inferred_t", ignoreIfNotExists=True, **base
    )
    check_equal("drop_table ignoreIfNotExists dropped", again.get("dropped"), False)
    expect_error(
        "drop_table missing -> PaimonError",
        "PaimonError",
        op="drop_table",
        identifier="demo.inferred_t",
        **base
    )
    expect_error(
        "drop_database non-empty without cascade -> PaimonError",
        "PaimonError",
        op="drop_database",
        database="demo",
        **base
    )
    dropped_db = invoke(op="drop_database", database="demo", cascade=True, **base)
    check_equal("drop_database cascade", dropped_db.get("dropped"), True)
    databases = invoke(op="list_databases", **base)
    check("drop_database demo gone", "demo" not in databases["databases"], repr(databases))
    again = invoke(
        op="drop_database", database="demo", ignoreIfNotExists=True, **base
    )
    check_equal("drop_database ignoreIfNotExists", again.get("dropped"), False)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        print("\nSMOKE HARNESS ERROR")
        traceback.print_exc()
        sys.exit(1)
