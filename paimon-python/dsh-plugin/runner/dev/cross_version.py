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
"""Cross-version compatibility check for ``paimon_runner.py``.

Runs the same JSON-in/JSON-out CRUD flow against whatever ``pypaimon`` is
installed in the interpreter that executes this script.  Designed for the
versions the plugin's version-switch UI installs, in particular:

* pypaimon 2.1.0  (``SnapshotManager.list_snapshots()`` available)
* pypaimon 1.4.2  (no ``list_snapshots()``; snapshots are read through
  ``get_latest_snapshot`` / ``get_snapshots_batch`` id windows)

Usage:

    /tmp/venvtest/bin/python runner/dev/cross_version.py
    /tmp/paimon-vs/venv/bin/python runner/dev/cross_version.py

The script never fails because optional snapshot metadata is absent: it
requires get_table to succeed and reports whether snapshot fields are present.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile

RUNNER = os.path.abspath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "paimon_runner.py")
)
PYTHON = os.environ.get("PAIMON_RUNNER_PYTHON") or sys.executable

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


def section(title):
    print("\n== %s" % title)


def run_raw(stdin_text):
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
    returncode, stdout, stderr = run_raw(json.dumps(request))
    lines = [line for line in stdout.splitlines() if line.strip()]
    if returncode != 0:
        raise AssertionError(
            "runner exited %d for %r\nstdout=%r\nstderr=%s"
            % (returncode, request.get("op"), stdout, stderr)
        )
    if len(lines) != 1:
        raise AssertionError(
            "expected one stdout line for %r, got %d\nstdout=%r\nstderr=%s"
            % (request.get("op"), len(lines), stdout, stderr)
        )
    envelope = json.loads(lines[0])
    if expect_ok:
        if envelope["ok"] is not True:
            raise AssertionError(
                "op %r failed: %r (stderr=%s)"
                % (request.get("op"), envelope.get("error"), stderr)
            )
        return envelope["result"]
    if envelope["ok"] is not False:
        raise AssertionError(
            "op %r unexpectedly succeeded: %r" % (request.get("op"), envelope.get("result"))
        )
    return envelope["error"]


def check_error(name, error_type, **request):
    error = invoke(expect_ok=False, **request)
    return check(
        name + " -> " + error_type,
        error.get("type") == error_type,
        "got %r" % (error.get("type"),),
    )


def main():
    print("runner : %s" % RUNNER)
    print("python : %s" % PYTHON)
    probe = subprocess.run(
        [
            PYTHON,
            "-c",
            "import importlib.metadata, sys; "
            "print(importlib.metadata.version('pypaimon')); "
            "print('%d.%d.%d' % sys.version_info[:3])",
        ],
        capture_output=True,
        text=True,
    )
    if probe.returncode != 0:
        print("FAIL: cannot import pypaimon:\n%s" % probe.stderr)
        return 2
    installed_version, python_version = probe.stdout.strip().splitlines()[:2]
    print("pypaimon: %s on Python %s" % (installed_version, python_version))

    root = tempfile.mkdtemp(prefix="paimon-runner-compat-", dir="/tmp")
    warehouse = os.path.join(root, "warehouse")
    os.makedirs(warehouse)
    print("warehouse: %s" % warehouse)
    base = {"warehouse": warehouse}
    try:
        run_suite(installed_version, python_version, base)
    finally:
        if FAILED:
            print("\nwarehouse kept for inspection: %s" % root)
        else:
            shutil.rmtree(root, ignore_errors=True)

    print("\n%d checks passed, %d failed" % (len(PASSED), len(FAILED)))
    if FAILED:
        for name, detail in FAILED:
            print("  FAILED: %s  %s" % (name, detail))
        return 1
    print("ALL GREEN on pypaimon %s" % installed_version)
    return 0


def run_suite(installed_version, python_version, base):
    section("env / protocol")
    env = invoke(op="env")
    check("env.python", env.get("python") == python_version, repr(env.get("python")))
    check(
        "env.pypaimon",
        env.get("pypaimon") == installed_version,
        "expected %r, got %r" % (installed_version, env.get("pypaimon")),
    )
    check("env.pyarrow", bool(env.get("pyarrow")), repr(env.get("pyarrow")))
    check_error("unknown op", "ValidationError", op="nope", **base)

    section("databases + append table")
    invoke(op="create_database", database="compat", **base)
    columns = [
        {"name": "id", "type": "BIGINT", "nullable": False},
        {"name": "name", "type": "STRING"},
        {"name": "score", "type": "INT"},
    ]
    invoke(
        op="create_table",
        identifier="compat.append_t",
        columns=columns,
        options={"bucket": "1"},
        **base
    )
    info = invoke(op="get_table", identifier="compat.append_t", **base)
    check("get_table.mode", info.get("mode") == "append", repr(info.get("mode")))
    check(
        "get_table.columns",
        [(c["name"], c["type"]) for c in info.get("columns", [])]
        == [("id", "BIGINT"), ("name", "STRING"), ("score", "INT")],
        repr(info.get("columns")),
    )
    check(
        "get_table empty snapshotCount",
        info.get("snapshotCount") in (0, None),
        repr(info.get("snapshotCount")),
    )
    check(
        "get_table empty latestSnapshotId",
        info.get("latestSnapshotId") is None,
        repr(info.get("latestSnapshotId")),
    )

    rows = [
        {"id": 1, "name": "alpha", "score": 10},
        {"id": 2, "name": "beta", "score": 20},
        {"id": 3, "name": "gamma", "score": 30},
    ]
    written = invoke(
        op="write", identifier="compat.append_t", rows=rows, mode="append", **base
    )
    check("write.rowCount", written.get("rowCount") == 3, repr(written.get("rowCount")))

    info = invoke(op="get_table", identifier="compat.append_t", **base)
    check(
        "get_table snapshotCount after write",
        info.get("snapshotCount") in (1, None),
        repr(info.get("snapshotCount")),
    )
    check(
        "get_table latestSnapshotId after write",
        isinstance(info.get("latestSnapshotId"), int)
        or info.get("latestSnapshotId") is None,
        repr(info.get("latestSnapshotId")),
    )

    snapshots = invoke(op="list_snapshots", identifier="compat.append_t", **base)
    entries = snapshots.get("snapshots")
    check("list_snapshots returns list", isinstance(entries, list), repr(entries))
    check("list_snapshots count", len(entries) == 1, repr(entries))
    if entries:
        entry = entries[0]
        check(
            "list_snapshots entry shape",
            all(key in entry for key in ("id", "timeMillis", "commitKind", "commitUser")),
            repr(entry),
        )
        check("list_snapshots id int", isinstance(entry.get("id"), int), repr(entry))
        check(
            "list_snapshots commitKind",
            entry.get("commitKind") in ("APPEND", "OVERWRITE"),
            repr(entry),
        )
    limited = invoke(
        op="list_snapshots", identifier="compat.append_t", limit=1, **base
    )
    check(
        "list_snapshots limit",
        len(limited.get("snapshots", [])) == 1,
        repr(limited.get("snapshots")),
    )

    section("read (append)")
    read = invoke(op="read", identifier="compat.append_t", **base)
    check("read.rowCount", read.get("rowCount") == 3, repr(read.get("rowCount")))
    check(
        "read.snapshotId",
        isinstance(read.get("snapshotId"), int) or read.get("snapshotId") is None,
        repr(read.get("snapshotId")),
    )
    filtered = invoke(
        op="read",
        identifier="compat.append_t",
        projection=["id", "name"],
        filter={"op": "gte", "field": "score", "value": 20},
        **base
    )
    check("read filter.rowCount", filtered.get("rowCount") == 2, repr(filtered.get("rowCount")))
    check(
        "read filter rows",
        sorted(row["id"] for row in filtered.get("rows", [])) == [2, 3],
        repr(filtered.get("rows")),
    )
    limited_read = invoke(op="read", identifier="compat.append_t", limit=2, **base)
    check(
        "read limit.truncated",
        limited_read.get("truncated") is True and limited_read.get("rowCount") == 2,
        repr(limited_read),
    )
    not_read = invoke(
        op="read",
        identifier="compat.append_t",
        filter={"op": "not", "children": [{"op": "eq", "field": "id", "value": 1}]},
        **base
    )
    check(
        "read not-filter rows",
        sorted(row["id"] for row in not_read.get("rows", [])) == [2, 3],
        repr(not_read.get("rows")),
    )
    check(
        "read not-filter postFiltered",
        not_read.get("postFiltered") is True,
        repr(not_read.get("postFiltered")),
    )

    # overwrite whole append table
    invoke(
        op="write",
        identifier="compat.append_t",
        rows=[{"id": 9, "name": "zeta", "score": 90}],
        mode="overwrite",
        **base
    )
    read = invoke(op="read", identifier="compat.append_t", **base)
    check(
        "overwrite rows",
        read.get("rows") == [{"id": 9, "name": "zeta", "score": 90}],
        repr(read.get("rows")),
    )

    section("primary-key table")
    invoke(
        op="create_table",
        identifier="compat.pk_t",
        columns=columns,
        primaryKeys=["id"],
        options={"bucket": "1"},
        **base
    )
    pk_info = invoke(op="get_table", identifier="compat.pk_t", **base)
    check("get_table pk mode", pk_info.get("mode") == "primary-key", repr(pk_info.get("mode")))
    check(
        "get_table pk primaryKeys",
        pk_info.get("primaryKeys") == ["id"],
        repr(pk_info.get("primaryKeys")),
    )
    invoke(
        op="write",
        identifier="compat.pk_t",
        rows=[{"id": 1, "name": "one", "score": 11}, {"id": 2, "name": "two", "score": 22}],
        mode="append",
        **base
    )
    invoke(
        op="write",
        identifier="compat.pk_t",
        rows=[{"id": 2, "name": "two-updated", "score": 222}],
        mode="append",
        **base
    )
    pk_rows = invoke(op="read", identifier="compat.pk_t", **base)
    check(
        "pk upsert rows",
        sorted(pk_rows.get("rows", []), key=lambda row: row["id"])
        == [
            {"id": 1, "name": "one", "score": 11},
            {"id": 2, "name": "two-updated", "score": 222},
        ],
        repr(pk_rows.get("rows")),
    )

    deleted = invoke(op="delete", identifier="compat.pk_t", keys=[{"id": 1}], **base)
    check("delete by keys.rowCount", deleted.get("rowCount") == 1, repr(deleted))
    check(
        "delete by keys.snapshotId",
        isinstance(deleted.get("snapshotId"), int) or deleted.get("snapshotId") is None,
        repr(deleted.get("snapshotId")),
    )
    deleted = invoke(
        op="delete",
        identifier="compat.pk_t",
        filter={"op": "eq", "field": "id", "value": 2},
        **base
    )
    check("delete by filter.rowCount", deleted.get("rowCount") == 1, repr(deleted))
    pk_rows = invoke(op="read", identifier="compat.pk_t", **base)
    check("pk after delete.rowCount", pk_rows.get("rowCount") == 0, repr(pk_rows.get("rowCount")))

    section("snapshots after mutations")
    snapshots = invoke(op="list_snapshots", identifier="compat.pk_t", **base)
    entries = snapshots.get("snapshots", [])
    check("pk list_snapshots non-empty", len(entries) >= 1, repr(entries))
    if len(entries) >= 2:
        check(
            "pk list_snapshots descending",
            all(
                entries[index]["id"] > entries[index + 1]["id"]
                for index in range(len(entries) - 1)
            ),
            repr([entry["id"] for entry in entries]),
        )
    info = invoke(op="get_table", identifier="compat.pk_t", **base)
    check(
        "pk get_table snapshotCount",
        info.get("snapshotCount") is None or info.get("snapshotCount") >= 1,
        repr(info.get("snapshotCount")),
    )

    section("truncate / drop")
    truncated = invoke(op="truncate", identifier="compat.pk_t", **base)
    check(
        "truncate.snapshotId",
        isinstance(truncated.get("snapshotId"), int) or truncated.get("snapshotId") is None,
        repr(truncated),
    )
    check_error(
        "delete on append table",
        "UnsupportedError",
        op="delete",
        identifier="compat.append_t",
        keys=[{"id": 9}],
        **base
    )
    check_error(
        "get_table missing table",
        "PaimonError",
        op="get_table",
        identifier="compat.absent_t",
        **base
    )
    invoke(op="drop_table", identifier="compat.append_t", **base)
    invoke(op="drop_table", identifier="compat.pk_t", **base)
    invoke(op="drop_database", database="compat", cascade=True, **base)
    databases = invoke(op="list_databases", **base)
    check(
        "list_databases clean after drop",
        "compat" not in databases.get("databases", []),
        repr(databases),
    )


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        import traceback

        print("\nCOMPAT HARNESS ERROR")
        traceback.print_exc()
        sys.exit(1)
