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
"""Paimon catalog runner for the `@apache/dsh-paimon` DSH bundle.

Protocol (CONTRACT.md section 1):

* command: ``<venvPython> -u <pluginDir>/runner/paimon_runner.py``
* stdin: one UTF-8 JSON request object, read until EOF
* stdout: exactly one UTF-8 JSON envelope (single line + newline)
* stderr: diagnostics only
* exit code: 0 whenever the envelope was written (including ``ok:false``)

Nothing heavy (pypaimon, pyarrow, pandas) is imported at module import time, so
``env`` and version/validation failures stay fast and clear.
"""

import base64
import datetime
import decimal
import json
import math
import re
import sys
import traceback

# ---------------------------------------------------------------------------
# Errors and envelope plumbing
# ---------------------------------------------------------------------------

ERROR_VALIDATION = "ValidationError"
ERROR_UNSUPPORTED = "UnsupportedError"
ERROR_PAIMON = "PaimonError"
ERROR_RUNTIME = "RuntimeError"

HARD_ROW_CAP = 10000
DEFAULT_DELETE_LIMIT = 1000
HARD_DELETE_CAP = 10000
DEFAULT_SNAPSHOT_LIMIT = 100
HARD_SNAPSHOT_CAP = 1000
DEFAULT_AGGREGATE_LIMIT = 1000
HARD_AGGREGATE_LIMIT = 10000
#: Rows one `aggregate` call may scan before it refuses and asks for a filter.
AGGREGATE_SCAN_CAP = 5_000_000
AGGREGATE_OPS = ("count", "countDistinct", "sum", "avg", "min", "max")


class RunnerError(Exception):
    """Base class for errors that map onto the contract error envelope."""

    error_type = ERROR_RUNTIME

    def __init__(self, message, traceback_text=""):
        super(RunnerError, self).__init__(message)
        self.message = message
        self.traceback_text = traceback_text


class ValidationError(RunnerError):
    error_type = ERROR_VALIDATION


class UnsupportedError(RunnerError):
    error_type = ERROR_UNSUPPORTED


class PaimonError(RunnerError):
    error_type = ERROR_PAIMON


def _log(message):
    """Diagnostics go to stderr only; stdout is reserved for the envelope."""
    try:
        sys.stderr.write("paimon_runner: %s\n" % (message,))
        sys.stderr.flush()
    except Exception:
        pass


def _warn(message):
    """Non-fatal diagnostic (stderr) for best-effort metadata lookups."""
    _log("warning: %s" % (message,))


def _short_message(value, limit=600):
    text = str(value).strip()
    if not text:
        text = value.__class__.__name__
    text = " ".join(text.split())
    if len(text) > limit:
        text = text[: limit - 3] + "..."
    return text


# ---------------------------------------------------------------------------
# Environment / version discovery (no heavy imports)
# ---------------------------------------------------------------------------


def _python_version():
    return "%d.%d.%d" % sys.version_info[:3]


def _distribution_version(name):
    try:
        from importlib import metadata

        try:
            return metadata.version(name)
        except Exception:
            return None
    except Exception:  # pragma: no cover - Python < 3.8 without backport
        return None


def _pypaimon_version():
    version = _distribution_version("pypaimon")
    if version:
        return version
    # Fall back to a wrapper attribute without importing the package.
    try:
        import pypaimon  # noqa: F401  (only reaches here when metadata is absent)

        for attr in ("__version__", "VERSION", "version"):
            candidate = getattr(pypaimon, attr, None)
            if isinstance(candidate, str):
                return candidate
    except Exception:
        pass
    return None


def _envelope_env():
    return {"python": _python_version(), "pypaimon": _pypaimon_version()}


def _require_pypaimon():
    """Import pypaimon lazily; fail with a clear UnsupportedError."""
    try:
        import pypaimon  # noqa: F401
    except Exception as exc:  # pragma: no cover - depends on install
        raise UnsupportedError(
            "pypaimon is not installed or failed to import (%s); install it with "
            "`pip install pypaimon==2.1.0`" % _short_message(exc)
        )
    return pypaimon


def _require_pyarrow():
    try:
        import pyarrow  # noqa: F401
    except Exception as exc:  # pragma: no cover
        raise UnsupportedError(
            "pyarrow is not installed or failed to import (%s)"
            % _short_message(exc)
        )
    return pyarrow


def _installed_label():
    version = _pypaimon_version()
    return version or "unknown"


def _pypaimon_major_version():
    version = _pypaimon_version()
    if not version:
        return None
    try:
        return int(str(version).split(".")[0].split("-")[0])
    except (TypeError, ValueError):
        return None


def _can_push_filter_with_projection():
    """pypaimon 2.x applies filters correctly alongside a projection.

    pypaimon 1.x keeps the predicate's full-schema field index while reading
    a projected row, so ``with_filter(...).with_projection(...)`` silently
    loses the filter.  Unknown versions are treated as modern.
    """
    major = _pypaimon_major_version()
    return major is None or major >= 2


def _require_attr(obj, name, hint):
    if not hasattr(obj, name):
        raise UnsupportedError(
            "pypaimon %s does not provide %s; %s"
            % (_installed_label(), name, hint)
        )
    return getattr(obj, name)


# ---------------------------------------------------------------------------
# Generic request validation helpers
# ---------------------------------------------------------------------------


def _as_str(value, field, allow_empty=False):
    if not isinstance(value, str) or (not allow_empty and not value.strip()):
        raise ValidationError("`%s` must be a non-empty string" % field)
    return value


def _as_bool(value, field, default=False):
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    raise ValidationError("`%s` must be a boolean" % field)


def _as_int(value, field, default=None, minimum=None, maximum=None):
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError("`%s` must be an integer" % field)
    if minimum is not None and value < minimum:
        raise ValidationError("`%s` must be >= %d" % (field, minimum))
    if maximum is not None and value > maximum:
        raise ValidationError("`%s` must be <= %d" % (field, maximum))
    return value


def _as_object(value, field):
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValidationError("`%s` must be an object" % field)
    return value


def _string_options(options, field):
    result = {}
    for key, value in _as_object(options, field).items():
        if not isinstance(key, str) or not key.strip():
            raise ValidationError("`%s` keys must be non-empty strings" % field)
        if value is None:
            continue
        if isinstance(value, bool):
            result[key] = "true" if value else "false"
        elif isinstance(value, (int, float)):
            result[key] = str(value)
        elif isinstance(value, str):
            result[key] = value
        else:
            raise ValidationError(
                "`%s.%s` must be a string, number or boolean" % (field, key)
            )
    return result


def _parse_identifier(value, field="identifier"):
    text = _as_str(value, field)
    parts = text.split(".")
    if len(parts) != 2 or not parts[0].strip() or not parts[1].strip():
        raise ValidationError(
            "`%s` must use the form \"database.table\", got %r" % (field, text)
        )
    return parts[0].strip(), parts[1].strip()


def _warehouse(request):
    warehouse = request.get("warehouse")
    if not isinstance(warehouse, str) or not warehouse.strip():
        raise ValidationError("`warehouse` is required and must be a non-empty string")
    return warehouse


def _catalog(request):
    _require_pypaimon()
    from pypaimon.catalog.catalog_factory import CatalogFactory

    warehouse = _warehouse(request)
    catalog_options = _string_options(
        request.get("catalogOptions"), "catalogOptions"
    )
    config = {"warehouse": warehouse}
    config.update(catalog_options)
    try:
        return CatalogFactory.create(config)
    except Exception as exc:
        raise PaimonError(
            "cannot open Paimon catalog at %r: %s"
            % (warehouse, _short_message(exc))
        )


# ---------------------------------------------------------------------------
# pypaimon error translation
# ---------------------------------------------------------------------------


def _is_not_exist(exc):
    return "NotExist" in exc.__class__.__name__


def _is_already_exist(exc):
    return "AlreadyExist" in exc.__class__.__name__


def _paimon_failure(action, exc):
    return PaimonError("%s: %s" % (action, _short_message(exc)))


def _get_table(catalog, identifier, identifier_label):
    try:
        return catalog.get_table(identifier)
    except Exception as exc:
        if _is_not_exist(exc):
            raise PaimonError("table %r does not exist" % identifier_label)
        raise _paimon_failure("cannot load table %r" % identifier_label, exc)


def _try_get_table(catalog, identifier):
    """Return (table, True) or (None, False) when the table does not exist."""
    try:
        return catalog.get_table(identifier), True
    except Exception as exc:
        if _is_not_exist(exc):
            return None, False
        raise


# ---------------------------------------------------------------------------
# Paimon type parsing (Paimon SQL type strings -> pypaimon DataType objects)
# ---------------------------------------------------------------------------

_TYPE_NAME_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*(?::\s*)?(.+)$")


def _split_top_level(text, separator=","):
    parts = []
    depth = 0
    current = []
    quote = None
    for char in text:
        if quote is not None:
            current.append(char)
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
            current.append(char)
            continue
        if char in "<(":
            depth += 1
        elif char in ">)":
            depth -= 1
        if char == separator and depth == 0:
            parts.append("".join(current))
            current = []
            continue
        current.append(char)
    parts.append("".join(current))
    return [part.strip() for part in parts if part.strip()]


def _parse_type_string(type_string, field_ids):
    """Parse one Paimon SQL type string into a pypaimon DataType.

    ``field_ids`` is a one-element list used as a mutable counter so nested
    ROW fields receive unique ids.
    """
    _require_pypaimon()
    from pypaimon.schema.data_types import (
        ArrayType,
        AtomicType,
        DataTypeParser,
        MapType,
        RowType,
    )

    if not isinstance(type_string, str) or not type_string.strip():
        raise ValidationError("column type must be a non-empty string")

    text = type_string.strip()
    upper = text.upper()
    nullable = True
    for suffix, value in ((" NOT NULL", False), (" NULL", True)):
        if upper.endswith(suffix):
            nullable = value
            text = text[: -len(suffix)].strip()
            upper = text.upper()
            break

    try:
        if upper.startswith("ARRAY<") and upper.endswith(">"):
            return ArrayType(
                nullable, _parse_type_string(text[text.index("<") + 1 : -1], field_ids)
            )
        if upper.startswith("MAP<") and upper.endswith(">"):
            inner = text[text.index("<") + 1 : -1]
            parts = _split_top_level(inner)
            if len(parts) != 2:
                raise ValidationError(
                    "MAP type needs exactly two type arguments: %r" % type_string
                )
            return MapType(
                nullable,
                _parse_type_string(parts[0], field_ids),
                _parse_type_string(parts[1], field_ids),
            )
        if upper.startswith("ROW<") and upper.endswith(">"):
            inner = text[text.index("<") + 1 : -1]
            fields = []
            for part in _split_top_level(inner):
                match = _TYPE_NAME_RE.match(part.strip())
                if not match:
                    raise ValidationError(
                        "cannot parse ROW field %r in %r" % (part, type_string)
                    )
                field_id = field_ids[0]
                field_ids[0] += 1
                fields.append(
                    _make_data_field(
                        field_id,
                        match.group(1),
                        _parse_type_string(match.group(2), field_ids),
                        None,
                    )
                )
            return RowType(nullable, fields)
        if "<" in text:
            raise UnsupportedError(
                "composite type %r is not supported; supported composite types are "
                "ARRAY<...>, MAP<...> and ROW<...>" % type_string
            )
        parsed = DataTypeParser.parse_data_type(text)
        parsed.nullable = nullable
        return parsed
    except (ValidationError, UnsupportedError):
        raise
    except Exception as exc:
        raise UnsupportedError(
            "pypaimon %s cannot parse type %r: %s"
            % (_installed_label(), type_string, _short_message(exc))
        )


def _make_data_field(field_id, name, data_type, description):
    from pypaimon.schema.data_types import DataField

    field = DataField(field_id, name, data_type, description=description or None)
    return field


def _type_string(data_type):
    """Paimon type string without the top-level NOT NULL suffix."""
    text = str(data_type)
    if text.endswith(" NOT NULL"):
        text = text[: -len(" NOT NULL")]
    return text


# ---------------------------------------------------------------------------
# Arrow <-> JSON value conversion
# ---------------------------------------------------------------------------


def _json_safe(value):
    """Best-effort fallback for values outside the documented encoding."""
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, datetime.datetime):
        return _format_datetime(value)
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return str(value)


def _format_datetime(value):
    if value.tzinfo is not None:
        value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return value.strftime("%Y-%m-%d %H:%M:%S.%f")


def _arrow_value_to_json(value, pa_type):
    """Decode one Arrow value into the CONTRACT.md JSON encoding."""
    if value is None:
        return None
    pa = _require_pyarrow()
    try:
        if pa.types.is_boolean(pa_type):
            return bool(value)
        if pa.types.is_integer(pa_type):
            return int(value)
        if pa.types.is_floating(pa_type):
            number = float(value)
            if math.isnan(number) or math.isinf(number):
                return None
            return number
        if pa.types.is_decimal(pa_type):
            return str(value)
        if pa.types.is_string(pa_type) or pa.types.is_large_string(pa_type):
            return str(value)
        if (
            pa.types.is_binary(pa_type)
            or pa.types.is_large_binary(pa_type)
            or pa.types.is_fixed_size_binary(pa_type)
        ):
            return base64.b64encode(bytes(value)).decode("ascii")
        if pa.types.is_date(pa_type):
            if isinstance(value, datetime.datetime):
                return value.date().isoformat()
            return value.isoformat()
        if pa.types.is_timestamp(pa_type):
            if not isinstance(value, datetime.datetime):
                value = datetime.datetime.fromtimestamp(float(value))
            return _format_datetime(value)
        if pa.types.is_time(pa_type):
            return str(value)
        if pa.types.is_list(pa_type) or pa.types.is_large_list(pa_type):
            return [_arrow_value_to_json(item, pa_type.value_type) for item in value]
        if pa.types.is_fixed_size_list(pa_type):
            return [_arrow_value_to_json(item, pa_type.value_type) for item in value]
        if pa.types.is_map(pa_type):
            result = {}
            for key, item in value:
                key_json = _arrow_value_to_json(key, pa_type.key_type)
                if not isinstance(key_json, str):
                    key_json = str(key_json)
                result[key_json] = _arrow_value_to_json(item, pa_type.item_type)
            return result
        if pa.types.is_struct(pa_type):
            result = {}
            for index in range(pa_type.num_fields):
                field = pa_type.field(index)
                child = value.get(field.name) if isinstance(value, dict) else None
                result[field.name] = _arrow_value_to_json(child, field.type)
            return result
    except (ValidationError, UnsupportedError):
        raise
    except Exception:
        return _json_safe(value)
    return _json_safe(value)


def _parse_date(value, field_name):
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    if isinstance(value, str):
        text = value.strip()
        try:
            return datetime.date.fromisoformat(text[:10])
        except ValueError:
            pass
    raise ValidationError(
        "column %r expects a DATE encoded as \"YYYY-MM-DD\"" % field_name
    )


def _parse_timestamp(value, pa_type, field_name):
    tz = getattr(pa_type, "tz", None)
    if isinstance(value, datetime.datetime):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        candidate = text.replace("T", " ", 1) if "T" in text and "+" not in text else text
        # Support both "2024-01-01 00:00:00.123456" and ISO-8601 forms.
        try:
            parsed = datetime.datetime.fromisoformat(candidate)
        except ValueError:
            try:
                parsed = datetime.datetime.fromisoformat(text)
            except ValueError:
                raise ValidationError(
                    "column %r expects a TIMESTAMP encoded as "
                    "\"YYYY-MM-DD HH:MM:SS.ffffff\"" % field_name
                )
    else:
        raise ValidationError(
            "column %r expects a TIMESTAMP encoded as "
            "\"YYYY-MM-DD HH:MM:SS.ffffff\"" % field_name
        )
    if tz:
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        else:
            parsed = parsed.astimezone(datetime.timezone.utc)
    else:
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return parsed


def _parse_time(value, field_name):
    if isinstance(value, datetime.time):
        return value
    if isinstance(value, str):
        text = value.strip()
        for pattern in ("%H:%M:%S.%f", "%H:%M:%S", "%H:%M"):
            try:
                return datetime.datetime.strptime(text, pattern).time()
            except ValueError:
                continue
    raise ValidationError(
        "column %r expects a TIME encoded as \"HH:MM:SS[.ffffff]\"" % field_name
    )


def _parse_binary(value, field_name):
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        try:
            return base64.b64decode(value.encode("ascii"), validate=True)
        except Exception:
            raise ValidationError(
                "column %r expects a BYTES/BINARY value encoded as base64"
                % field_name
            )
    raise ValidationError(
        "column %r expects a BYTES/BINARY value encoded as base64" % field_name
    )


def _json_to_arrow_value(value, pa_type, field_name):
    """Encode one CONTRACT.md JSON value into a python value for Arrow."""
    if value is None:
        return None
    pa = _require_pyarrow()
    try:
        if pa.types.is_boolean(pa_type):
            return bool(value)
        if pa.types.is_integer(pa_type):
            return int(value)
        if pa.types.is_floating(pa_type):
            return float(value)
        if pa.types.is_decimal(pa_type):
            return decimal.Decimal(str(value))
        if pa.types.is_string(pa_type) or pa.types.is_large_string(pa_type):
            return value if isinstance(value, str) else str(value)
        if (
            pa.types.is_binary(pa_type)
            or pa.types.is_large_binary(pa_type)
            or pa.types.is_fixed_size_binary(pa_type)
        ):
            return _parse_binary(value, field_name)
        if pa.types.is_date(pa_type):
            return _parse_date(value, field_name)
        if pa.types.is_timestamp(pa_type):
            return _parse_timestamp(value, pa_type, field_name)
        if pa.types.is_time(pa_type):
            return _parse_time(value, field_name)
        if pa.types.is_list(pa_type) or pa.types.is_large_list(pa_type):
            if not isinstance(value, (list, tuple)):
                raise ValidationError("column %r expects an ARRAY value" % field_name)
            return [
                _json_to_arrow_value(item, pa_type.value_type, field_name)
                for item in value
            ]
        if pa.types.is_fixed_size_list(pa_type):
            if not isinstance(value, (list, tuple)):
                raise ValidationError("column %r expects an ARRAY value" % field_name)
            return [
                _json_to_arrow_value(item, pa_type.value_type, field_name)
                for item in value
            ]
        if pa.types.is_map(pa_type):
            if isinstance(value, dict):
                items = list(value.items())
            elif isinstance(value, (list, tuple)):
                items = []
                for entry in value:
                    if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                        raise ValidationError(
                            "column %r expects a MAP value as a JSON object"
                            % field_name
                        )
                    items.append((entry[0], entry[1]))
            else:
                raise ValidationError(
                    "column %r expects a MAP value as a JSON object" % field_name
                )
            return [
                (
                    _json_to_arrow_value(key, pa_type.key_type, field_name),
                    _json_to_arrow_value(item, pa_type.item_type, field_name),
                )
                for key, item in items
            ]
        if pa.types.is_struct(pa_type):
            if not isinstance(value, dict):
                raise ValidationError("column %r expects a ROW value as an object" % field_name)
            known = {pa_type.field(index).name for index in range(pa_type.num_fields)}
            unknown = [key for key in value if key not in known]
            if unknown:
                raise ValidationError(
                    "column %r has unknown ROW field(s) %s" % (field_name, unknown)
                )
            result = {}
            for index in range(pa_type.num_fields):
                field = pa_type.field(index)
                result[field.name] = _json_to_arrow_value(
                    value.get(field.name), field.type, field_name + "." + field.name
                )
            return result
    except (ValidationError, UnsupportedError):
        raise
    except Exception as exc:
        raise ValidationError(
            "cannot encode value for column %r: %s" % (field_name, _short_message(exc))
        )
    return value


def _table_pa_schema(table, relax_nullable=False):
    _require_pyarrow()
    from pypaimon.schema.data_types import PyarrowFieldParser

    pa_schema = PyarrowFieldParser.from_paimon_schema(table.table_schema.fields)
    if relax_nullable:
        import pyarrow as pa

        pa_schema = pa.schema(
            [field.with_nullable(True) for field in pa_schema],
            metadata=pa_schema.metadata,
        )
    return pa_schema


def _rows_to_arrow(table, rows, relax_nullable=False, rowkind_default=None):
    """Convert JSON rows (dicts) into a pyarrow.Table matching the table."""
    pa = _require_pyarrow()
    pa_schema = _table_pa_schema(table, relax_nullable=relax_nullable)
    names = list(pa_schema.names)
    converted = []
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            raise ValidationError("rows[%d] must be an object" % index)
        unknown = [key for key in row if key not in names]
        if unknown:
            raise ValidationError(
                "rows[%d] has unknown column(s) %s; table columns are %s"
                % (index, sorted(unknown), names)
            )
        values = {}
        for name in names:
            field = pa_schema.field(name)
            values[name] = _json_to_arrow_value(row.get(name), field.type, name)
        if rowkind_default is not None and rowkind_default[0] in names:
            rowkind_name = rowkind_default[0]
            if values.get(rowkind_name) is None:
                values[rowkind_name] = rowkind_default[1]
        converted.append(values)
    try:
        return pa.Table.from_pylist(converted, schema=pa_schema)
    except Exception as exc:
        raise ValidationError(
            "rows cannot be converted to the table schema: %s"
            % _short_message(exc)
        )


def _decode_batch(batch, column_names):
    """Decode an Arrow record batch into JSON-safe row dicts."""
    pa = _require_pyarrow()
    available = list(batch.schema.names)
    names = [name for name in column_names if name in available]
    types = {field.name: field.type for field in batch.schema}
    result = []
    for record in batch.to_pylist():
        row = {}
        for name in names:
            row[name] = _arrow_value_to_json(record.get(name), types[name])
        result.append(row)
    return result


# ---------------------------------------------------------------------------
# Catalog object helpers
# ---------------------------------------------------------------------------


def _snapshot_manager(table):
    if not hasattr(table, "snapshot_manager"):
        raise UnsupportedError(
            "pypaimon %s does not expose table.snapshot_manager(); snapshot "
            "operations need pypaimon >= 1.3" % _installed_label()
        )
    return table.snapshot_manager()


def _latest_snapshot_id(table):
    """Best-effort latest snapshot id; snapshot metadata is never fatal.

    Older pypaimon releases (<= 1.4.x) do not expose ``list_snapshots()`` on
    ``SnapshotManager``; a read/write/truncate/delete must still succeed when
    the snapshot id cannot be reported, so a failure degrades to ``None``.
    """
    try:
        manager = _snapshot_manager(table)
        getter = getattr(manager, "get_latest_snapshot", None)
        if not callable(getter):
            lister = getattr(manager, "list_snapshots", None)
            if not callable(lister):
                return None
            snapshots = list(lister() or [])
            if not snapshots:
                return None
            return max(int(getattr(snapshot, "id", 0)) for snapshot in snapshots)
        snapshot = getter()
        return None if snapshot is None else int(snapshot.id)
    except Exception as exc:
        _warn("cannot read the latest snapshot: %s" % _short_message(exc))
        return None


def _snapshot_window(manager, limit):
    """Newest ``limit`` snapshots via id-window lookups (pypaimon 1.4.x)."""
    getter = getattr(manager, "get_latest_snapshot", None)
    if not callable(getter):
        raise UnsupportedError(
            "pypaimon %s does not expose snapshot listing; snapshots need "
            "pypaimon >= 1.3 with SnapshotManager.get_latest_snapshot()"
            % _installed_label()
        )
    latest = getter()
    if latest is None:
        return []
    latest_id = int(latest.id)
    low = max(1, latest_id - limit + 1)
    earliest_getter = getattr(manager, "try_get_earliest_snapshot", None)
    if callable(earliest_getter):
        try:
            earliest = earliest_getter()
        except Exception:
            earliest = None
        if earliest is not None:
            low = max(low, int(earliest.id))
    ids = list(range(latest_id, low - 1, -1))
    if not ids:
        return []

    snapshots = []
    batch = getattr(manager, "get_snapshots_batch", None)
    if callable(batch):
        try:
            batch_result = batch(ids)
        except Exception:
            batch_result = None
        if isinstance(batch_result, dict):
            batch_result = list(batch_result.values())
        elif batch_result is not None and not isinstance(batch_result, (list, tuple)):
            batch_result = list(batch_result)
        if batch_result is not None:
            snapshots = [snapshot for snapshot in batch_result if snapshot is not None]
    if not snapshots:
        by_id = getattr(manager, "get_snapshot_by_id", None)
        if callable(by_id):
            for snapshot_id in ids:
                try:
                    snapshot = by_id(snapshot_id)
                except Exception:
                    snapshot = None
                if snapshot is not None:
                    snapshots.append(snapshot)
    return snapshots


def _list_snapshot_objects(table, limit=DEFAULT_SNAPSHOT_LIMIT):
    try:
        manager = _snapshot_manager(table)
    except UnsupportedError:
        raise
    except Exception as exc:
        raise _paimon_failure("cannot list snapshots", exc)
    lister = getattr(manager, "list_snapshots", None)
    if callable(lister):
        try:
            snapshots = list(lister() or [])
        except Exception as exc:
            raise _paimon_failure("cannot list snapshots", exc)
        snapshots.sort(key=lambda snapshot: int(getattr(snapshot, "id", 0)), reverse=True)
        return snapshots[:limit]
    try:
        snapshots = _snapshot_window(manager, limit)
    except (ValidationError, UnsupportedError):
        raise
    except Exception as exc:
        raise _paimon_failure("cannot list snapshots", exc)
    snapshots.sort(key=lambda snapshot: int(getattr(snapshot, "id", 0)), reverse=True)
    return snapshots[:limit]


def _table_options_dict(table):
    schema = getattr(table, "table_schema", None)
    options = getattr(schema, "options", None)
    return dict(options or {})


def _option_is_true(options, key):
    value = options.get(key)
    return str(value).strip().lower() in ("true", "1", "yes")


def _table_mode(table):
    primary_keys = list(getattr(table.table_schema, "primary_keys", []) or [])
    if primary_keys:
        return "primary-key"
    options = _table_options_dict(table)
    if _option_is_true(options, "data-evolution.enabled"):
        return "data-evolution"
    if _option_is_true(options, "row-tracking.enabled") and _table_bucket(table) == -1:
        return "data-evolution"
    return "append"


def _table_bucket(table):
    try:
        bucket = table.options.bucket()
        if isinstance(bucket, int):
            return bucket
    except Exception:
        pass
    raw = _table_options_dict(table).get("bucket")
    try:
        return int(raw)
    except Exception:
        return None


def _columns_info(table):
    columns = []
    for field in table.table_schema.fields:
        columns.append(
            {
                "name": field.name,
                "type": _type_string(field.type),
                "nullable": bool(field.type.nullable),
                "comment": field.description or "",
            }
        )
    return columns


def _table_info(table, identifier_label):
    # Snapshot metadata is reported best-effort: get_table's job is the table
    # schema/mode/options, so an older pypaimon without snapshot listing must
    # not fail the op.
    snapshot_count = None
    latest = _latest_snapshot_id(table)
    try:
        manager = _snapshot_manager(table)
        lister = getattr(manager, "list_snapshots", None)
        if callable(lister):
            snapshot_count = len(list(lister() or []))
    except Exception:
        snapshot_count = None
    return {
        "identifier": identifier_label,
        "mode": _table_mode(table),
        "columns": _columns_info(table),
        "partitionKeys": list(table.table_schema.partition_keys or []),
        "primaryKeys": list(table.table_schema.primary_keys or []),
        "bucket": _table_bucket(table),
        "options": _table_options_dict(table),
        "snapshotCount": snapshot_count,
        "latestSnapshotId": latest,
    }


def _table_field_types(table):
    """Map of column name -> pyarrow type for literal conversion."""
    pa_schema = _table_pa_schema(table)
    return {field.name: field.type for field in pa_schema}


# ---------------------------------------------------------------------------
# Filter grammar
# ---------------------------------------------------------------------------

_FILTER_LEAF_OPS = {
    "eq",
    "ne",
    "lt",
    "lte",
    "gt",
    "gte",
    "isNull",
    "isNotNull",
    "in",
    "startsWith",
}


def _validate_filter_node(node, table, path="filter"):
    if not isinstance(node, dict):
        raise ValidationError("%s must be an object" % path)
    op = node.get("op")
    if not isinstance(op, str) or not op.strip():
        raise ValidationError("%s.op must be a non-empty string" % path)
    op = op.strip()
    if op in ("and", "or", "not"):
        children = node.get("children")
        if not isinstance(children, list) or not children:
            raise ValidationError("%s.children must be a non-empty array" % path)
        minimum = 2 if op in ("and", "or") else 1
        if len(children) < minimum:
            raise ValidationError(
                "%s.children must contain at least %d entries" % (path, minimum)
            )
        for index, child in enumerate(children):
            _validate_filter_node(child, table, "%s.children[%d]" % (path, index))
        return
    if op not in _FILTER_LEAF_OPS:
        raise ValidationError(
            "%s.op %r is not supported; expected one of %s"
            % (path, op, sorted(_FILTER_LEAF_OPS | {"and", "or", "not"}))
        )
    field = node.get("field")
    if not isinstance(field, str) or not field.strip():
        raise ValidationError("%s.field must be a non-empty string" % path)
    if field not in table.field_names:
        raise ValidationError(
            "%s.field %r is not a column of the table (columns: %s)"
            % (path, field, list(table.field_names))
        )
    if op in ("isNull", "isNotNull"):
        return
    if op == "in":
        values = node.get("values")
        if not isinstance(values, list):
            raise ValidationError("%s.values must be an array for `in`" % path)
        return
    if "value" not in node:
        raise ValidationError("%s.value is required for op %r" % (path, op))


def _literal_for_field(value, pa_type, field_name):
    """Convert a JSON literal into the python type the predicate expects."""
    return _json_to_arrow_value(value, pa_type, field_name)


def _build_predicate(node, table, predicate_builder, field_types):
    """Build a pypaimon Predicate tree; returns (predicate, pushed_down)."""
    op = node.get("op")
    if op in ("and", "or"):
        children = []
        for child in node["children"]:
            predicate, pushed = _build_predicate(
                child, table, predicate_builder, field_types
            )
            if not pushed:
                return None, False
            children.append(predicate)
        if op == "and":
            return predicate_builder.and_predicates(children), True
        return predicate_builder.or_predicates(children), True
    if op == "not":
        return None, False
    field = node["field"]
    pa_type = field_types.get(field)
    if pa_type is None:
        return None, False
    if op == "isNull":
        return predicate_builder.is_null(field), True
    if op == "isNotNull":
        return predicate_builder.is_not_null(field), True
    if op == "startsWith":
        return predicate_builder.startswith(field, str(node.get("value"))), True
    if op == "in":
        try:
            literals = [
                _literal_for_field(value, pa_type, field) for value in node["values"]
            ]
            return predicate_builder.is_in(field, literals), True
        except Exception:
            return None, False
    methods = {
        "eq": "equal",
        "ne": "not_equal",
        "lt": "less_than",
        "lte": "less_or_equal",
        "gt": "greater_than",
        "gte": "greater_or_equal",
    }
    method = getattr(predicate_builder, methods[op], None)
    if method is None:
        return None, False
    try:
        literal = _literal_for_field(node.get("value"), pa_type, field)
        return method(field, literal), True
    except Exception:
        return None, False


def _number_or_none(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def _values_equal(left, right):
    if left is None or right is None:
        return left is None and right is None
    if isinstance(left, bool) or isinstance(right, bool):
        return left == right
    left_number = _number_or_none(left)
    right_number = _number_or_none(right)
    if left_number is not None and right_number is not None:
        return left_number == right_number
    return str(left) == str(right)


def _compare_values(left, right, operator):
    if left is None or right is None:
        return False
    left_number = _number_or_none(left)
    right_number = _number_or_none(right)
    if left_number is not None and right_number is not None:
        left_key, right_key = left_number, right_number
    else:
        left_key, right_key = str(left), str(right)
    if operator == "lt":
        return left_key < right_key
    if operator == "lte":
        return left_key <= right_key
    if operator == "gt":
        return left_key > right_key
    return left_key >= right_key


def _row_matches_filter(node, row):
    """Apply the structured filter to a decoded (JSON) row."""
    op = node["op"]
    if op == "and":
        return all(_row_matches_filter(child, row) for child in node["children"])
    if op == "or":
        return any(_row_matches_filter(child, row) for child in node["children"])
    if op == "not":
        return not _row_matches_filter(node["children"][0], row)
    value = row.get(node["field"])
    if op == "isNull":
        return value is None
    if op == "isNotNull":
        return value is not None
    if op == "eq":
        return _values_equal(value, node.get("value"))
    if op == "ne":
        return not _values_equal(value, node.get("value"))
    if op in ("lt", "lte", "gt", "gte"):
        return _compare_values(value, node.get("value"), op)
    if op == "in":
        return any(_values_equal(value, item) for item in node.get("values") or [])
    if op == "startsWith":
        return value is not None and str(value).startswith(str(node.get("value")))
    raise ValidationError("unsupported filter op %r" % op)


# ---------------------------------------------------------------------------
# Read helpers
# ---------------------------------------------------------------------------


def _normalize_projection(table, projection):
    if projection is None:
        return None
    if not isinstance(projection, list):
        raise ValidationError("`projection` must be an array of column names")
    if not projection:
        return None
    names = []
    seen = set()
    for index, name in enumerate(projection):
        if not isinstance(name, str) or not name.strip():
            raise ValidationError(
                "`projection[%d]` must be a non-empty string" % index
            )
        if name not in table.field_names:
            raise ValidationError(
                "`projection[%d]` %r is not a column of the table (columns: %s)"
                % (index, name, list(table.field_names))
            )
        if name not in seen:
            names.append(name)
            seen.add(name)
    return names


def _read_batch_rows(table, predicate, projection, limit):
    """Read up to ``limit`` rows (server-side limit) as JSON dicts."""
    read_builder = table.new_read_builder()
    if predicate is not None:
        read_builder = read_builder.with_filter(predicate)
    # pypaimon 1.x evaluates a pushed-down predicate against the *projected*
    # row while keeping the predicate's full-schema field index, so a filter
    # combined with a projection silently returns unfiltered rows.  On those
    # releases scan all columns and project after the filter instead.
    project_pushdown = projection is not None and (
        predicate is None or _can_push_filter_with_projection()
    )
    if project_pushdown:
        read_builder = read_builder.with_projection(projection)
    if limit is not None and limit > 0:
        try:
            read_builder = read_builder.with_limit(limit)
        except AttributeError:
            pass
    plan = read_builder.new_scan().plan()
    table_read = read_builder.new_read()
    batches = table_read.to_arrow(splits=plan.splits())
    if isinstance(batches, list):  # defensive: very old releases
        import pyarrow as pa

        batches = pa.Table.from_batches(batches)
    column_names = (
        projection if project_pushdown else list(table.field_names)
    )
    rows = []
    for batch in batches.to_batches():
        rows.extend(_decode_batch(batch, column_names))
    if projection is not None and not project_pushdown:
        rows = [_select_columns(row, projection) for row in rows]
    return rows, plan


def _read_streaming_rows(table, predicate, projection, limit, extra_scan_columns=None):
    """Iterate batches, stopping once ``limit`` rows were collected.

    Returns ``(rows, plan)``.
    """
    read_builder = table.new_read_builder()
    if predicate is not None:
        read_builder = read_builder.with_filter(predicate)
    # See _read_batch_rows: never combine a pushed-down filter with a
    # projection on pypaimon 1.x, where that combination is broken.
    project_pushdown = projection is not None and (
        predicate is None or _can_push_filter_with_projection()
    )
    scan_columns = None
    if project_pushdown:
        scan_columns = list(projection)
        if extra_scan_columns:
            for name in extra_scan_columns:
                if name not in scan_columns:
                    scan_columns.append(name)
        read_builder = read_builder.with_projection(scan_columns)
    plan = read_builder.new_scan().plan()
    table_read = read_builder.new_read()
    reader = table_read.to_arrow_batch_reader(plan.splits())
    output_columns = (
        projection if project_pushdown else list(table.field_names)
    )
    rows = []
    try:
        for batch in reader:
            if batch.num_rows == 0:
                continue
            decoded = _decode_batch(batch, scan_columns or output_columns)
            for row in decoded:
                rows.append(row)
                if limit is not None and len(rows) >= limit:
                    return rows, plan
    finally:
        close = getattr(reader, "close", None)
        if callable(close):
            try:
                close()
            except Exception:
                pass
    return rows, plan


def _select_columns(row, names):
    return {name: row.get(name) for name in names}


def _scan_all_rows(table, projection=None):
    """Read every row of the table (no row cap) as JSON dicts."""
    read_builder = table.new_read_builder()
    if projection is not None:
        read_builder = read_builder.with_projection(projection)
    plan = read_builder.new_scan().plan()
    table_read = read_builder.new_read()
    arrow_table = table_read.to_arrow(plan.splits())
    rows = []
    for batch in arrow_table.to_batches():
        rows.extend(
            _decode_batch(batch, projection or list(table.field_names))
        )
    return rows, plan


# ---------------------------------------------------------------------------
# Snapshot helpers
# ---------------------------------------------------------------------------


def _snapshot_summary(snapshot):
    return {
        "id": int(getattr(snapshot, "id", 0)),
        "timeMillis": int(getattr(snapshot, "time_millis", 0) or 0),
        "commitKind": str(getattr(snapshot, "commit_kind", "") or ""),
        "commitUser": str(getattr(snapshot, "commit_user", "") or ""),
    }


# ---------------------------------------------------------------------------
# Operations
# ---------------------------------------------------------------------------


def op_env(request):
    _require_pypaimon()
    pyarrow = _require_pyarrow()
    pandas_version = None
    try:
        import pandas

        pandas_version = pandas.__version__
    except Exception:
        pandas_version = None
    import platform as platform_module

    return {
        "python": _python_version(),
        "pypaimon": _pypaimon_version(),
        "pyarrow": getattr(pyarrow, "__version__", None),
        "pandas": pandas_version,
        "platform": platform_module.platform(),
    }


def op_list_databases(request):
    catalog = _catalog(request)
    try:
        databases = catalog.list_databases()
    except Exception as exc:
        raise _paimon_failure("cannot list databases", exc)
    return {"databases": sorted(str(name) for name in databases)}


def op_list_tables(request):
    catalog = _catalog(request)
    database = _as_str(request.get("database"), "database")
    try:
        names = catalog.list_tables(database)
    except Exception as exc:
        if _is_not_exist(exc):
            raise PaimonError("database %r does not exist" % database)
        raise _paimon_failure("cannot list tables of database %r" % database, exc)
    return {
        "tables": [
            {"name": str(name), "identifier": "%s.%s" % (database, name)}
            for name in sorted(str(name) for name in names)
        ]
    }


def op_create_database(request):
    catalog = _catalog(request)
    database = _as_str(request.get("database"), "database")
    ignore_if_exists = _as_bool(
        request.get("ignoreIfExists"), "ignoreIfExists", default=False
    )
    try:
        existing = database in (catalog.list_databases() or [])
    except Exception:
        existing = False
    try:
        catalog.create_database(database, ignore_if_exists)
    except Exception as exc:
        if _is_already_exist(exc) and ignore_if_exists:
            return {"database": database, "created": False}
        raise _paimon_failure("cannot create database %r" % database, exc)
    return {"database": database, "created": not existing}


def op_drop_database(request):
    catalog = _catalog(request)
    database = _as_str(request.get("database"), "database")
    ignore_if_not_exists = _as_bool(
        request.get("ignoreIfNotExists"), "ignoreIfNotExists", default=False
    )
    cascade = _as_bool(request.get("cascade"), "cascade", default=False)
    try:
        existing = database in (catalog.list_databases() or [])
    except Exception:
        existing = True
    try:
        catalog.drop_database(database, ignore_if_not_exists, cascade)
    except Exception as exc:
        if _is_not_exist(exc) and ignore_if_not_exists:
            return {"database": database, "dropped": False}
        raise _paimon_failure("cannot drop database %r" % database, exc)
    return {"database": database, "dropped": existing}


def op_get_table(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    table = _get_table(catalog, identifier_label, identifier_label)
    return _table_info(table, identifier_label)


def _columns_from_request(request, field_ids):
    _require_pypaimon()
    columns = request.get("columns")
    if not isinstance(columns, list) or not columns:
        raise ValidationError("`columns` must be a non-empty array")
    fields = []
    seen = set()
    for index, entry in enumerate(columns):
        if not isinstance(entry, dict):
            raise ValidationError("`columns[%d]` must be an object" % index)
        name = entry.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValidationError("`columns[%d].name` must be a non-empty string" % index)
        name = name.strip()
        if name in seen:
            raise ValidationError("duplicate column name %r" % name)
        seen.add(name)
        type_string = entry.get("type")
        if not isinstance(type_string, str) or not type_string.strip():
            raise ValidationError(
                "`columns[%d].type` must be a Paimon SQL type string" % index
            )
        data_type = _parse_type_string(type_string, field_ids)
        nullable = entry.get("nullable")
        if nullable is not None and not isinstance(nullable, bool):
            raise ValidationError("`columns[%d].nullable` must be a boolean" % index)
        if nullable is not None:
            data_type.nullable = nullable
        comment = entry.get("comment")
        if comment is not None and not isinstance(comment, str):
            raise ValidationError("`columns[%d].comment` must be a string" % index)
        field_id = field_ids[0]
        field_ids[0] += 1
        fields.append(_make_data_field(field_id, name, data_type, comment))
    return fields


def _build_schema(fields, partition_keys, primary_keys, options):
    _require_pypaimon()
    from pypaimon.schema.schema import Schema

    names = [field.name for field in fields]
    for key in partition_keys:
        if key not in names:
            raise ValidationError("partition key %r is not a column" % key)
    for key in primary_keys:
        if key not in names:
            raise ValidationError("primary key %r is not a column" % key)
    try:
        return Schema(
            fields=fields,
            partition_keys=list(partition_keys),
            primary_keys=list(primary_keys),
            options=options,
        )
    except Exception as exc:
        raise ValidationError(
            "pypaimon rejected the table schema: %s" % _short_message(exc)
        )


# ---------------------------------------------------------------------------
# Schema evolution (`alter_table`)
# ---------------------------------------------------------------------------

_SCHEMA_CHANGE_ACTIONS = (
    "add_column",
    "drop_column",
    "rename_column",
    "update_column_type",
    "update_column_comment",
    "update_column_nullability",
    "update_table_comment",
    "set_option",
    "remove_option",
)


def _schema_change_kind(entry, index):
    """Normalize one change's `action` onto the snake_case vocabulary above."""
    raw = entry.get("action")
    if not isinstance(raw, str) or not raw.strip():
        raise ValidationError(
            "`changes[%d].action` is required; expected one of %s"
            % (index, ", ".join(_SCHEMA_CHANGE_ACTIONS))
        )
    kind = raw.strip()
    if kind in _SCHEMA_CHANGE_ACTIONS:
        return kind
    # Accept the pypaimon/Java camelCase spellings (addColumn, renameColumn, ...).
    normalized = kind.replace("_", "").replace("-", "").lower()
    for candidate in _SCHEMA_CHANGE_ACTIONS:
        if candidate.replace("_", "").lower() == normalized:
            return candidate
    raise ValidationError(
        "`changes[%d].action` = %r is not supported; expected one of %s"
        % (index, kind, ", ".join(_SCHEMA_CHANGE_ACTIONS))
    )


def _change_str(entry, index, field, required=True, allow_empty=False):
    """Read one string field of a change, rejecting blanks when it must be a name."""
    value = entry.get(field)
    if value is None:
        if required:
            raise ValidationError(
                "`changes[%d].%s` is required for action %r"
                % (index, field, entry.get("action"))
            )
        return None
    if not isinstance(value, str):
        raise ValidationError("`changes[%d].%s` must be a string" % (index, field))
    text = value if allow_empty else value.strip()
    if required and not allow_empty and not text:
        raise ValidationError(
            "`changes[%d].%s` must be a non-empty string" % (index, field)
        )
    return text


def _change_type(entry, index, field_ids):
    """Parse the `type` field of a change into a pypaimon DataType."""
    type_string = entry.get("type")
    if not isinstance(type_string, str) or not type_string.strip():
        raise ValidationError(
            "`changes[%d].type` is required (a Paimon SQL type such as STRING, "
            "BIGINT or DECIMAL(10,2))" % index
        )
    return _parse_type_string(type_string, field_ids)


def _change_nullable(entry, index, default=None):
    if entry.get("nullable") is None:
        return default
    value = entry.get("nullable")
    if not isinstance(value, bool):
        raise ValidationError("`changes[%d].nullable` must be a boolean" % index)
    return value


def _change_move(entry, index, name, move_class):
    """Translate `first` / `after` into a pypaimon Move, or None for "append at end"."""
    first = entry.get("first")
    after = entry.get("after")
    if first is not None and not isinstance(first, bool):
        raise ValidationError("`changes[%d].first` must be a boolean" % index)
    if after is not None and (not isinstance(after, str) or not after.strip()):
        raise ValidationError("`changes[%d].after` must be a column name" % index)
    if first is True and after is not None:
        raise ValidationError(
            "`changes[%d]` cannot set both `first` and `after`" % index
        )
    if first is True:
        return move_class.first(name)
    if after is not None:
        return move_class.after(name, after.strip())
    return None


def _change_option_value(value, index):
    """Option values are strings in pypaimon; accept JSON scalars and render them."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        return value
    raise ValidationError(
        "`changes[%d].value` must be a string, number or boolean" % index
    )


def _build_schema_changes(request):
    """Validate `changes` and translate each entry into a pypaimon SchemaChange."""
    _require_pypaimon()
    from pypaimon.schema.schema_change import Move, SchemaChange

    raw_changes = request.get("changes")
    if not isinstance(raw_changes, list) or not raw_changes:
        raise ValidationError(
            "`changes` must be a non-empty array of schema changes, such as "
            '[{"action": "add_column", "name": "channel", "type": "STRING"}]'
        )
    field_ids = [0]
    changes = []
    kinds = []
    for index, entry in enumerate(raw_changes):
        if not isinstance(entry, dict):
            raise ValidationError("`changes[%d]` must be an object" % index)
        kind = _schema_change_kind(entry, index)
        kinds.append(kind)
        if kind == "add_column":
            name = _change_str(entry, index, "name")
            data_type = _change_type(entry, index, field_ids)
            nullable = _change_nullable(entry, index)
            if nullable is not None:
                data_type.nullable = nullable
            comment = _change_str(
                entry, index, "comment", required=False, allow_empty=True
            )
            changes.append(
                SchemaChange.add_column(
                    name,
                    data_type,
                    comment=comment,
                    move=_change_move(entry, index, name, Move),
                )
            )
        elif kind == "drop_column":
            changes.append(SchemaChange.drop_column(_change_str(entry, index, "name")))
        elif kind == "rename_column":
            name = _change_str(entry, index, "name")
            new_name = _change_str(entry, index, "newName")
            changes.append(SchemaChange.rename_column(name, new_name))
        elif kind == "update_column_type":
            name = _change_str(entry, index, "name")
            data_type = _change_type(entry, index, field_ids)
            keep = entry.get("keepNullability")
            if keep is not None and not isinstance(keep, bool):
                raise ValidationError(
                    "`changes[%d].keepNullability` must be a boolean" % index
                )
            changes.append(
                SchemaChange.update_column_type(
                    name, data_type, keep_nullability=keep is True
                )
            )
        elif kind == "update_column_comment":
            name = _change_str(entry, index, "name")
            comment = _change_str(entry, index, "comment", allow_empty=True)
            changes.append(SchemaChange.update_column_comment(name, comment))
        elif kind == "update_column_nullability":
            name = _change_str(entry, index, "name")
            nullable = entry.get("nullable")
            if not isinstance(nullable, bool):
                raise ValidationError(
                    "`changes[%d].nullable` is required and must be a boolean "
                    "for update_column_nullability" % index
                )
            changes.append(SchemaChange.update_column_nullability(name, nullable))
        elif kind == "update_table_comment":
            comment = entry.get("comment")
            if comment is not None and not isinstance(comment, str):
                raise ValidationError(
                    "`changes[%d].comment` must be a string (or null to clear it)"
                    % index
                )
            changes.append(SchemaChange.update_comment(comment))
        elif kind == "set_option":
            key = _change_str(entry, index, "key")
            if entry.get("value") is None:
                raise ValidationError(
                    "`changes[%d].value` is required for set_option" % index
                )
            changes.append(
                SchemaChange.set_option(key, _change_option_value(entry.get("value"), index))
            )
        elif kind == "remove_option":
            changes.append(SchemaChange.remove_option(_change_str(entry, index, "key")))
        else:  # pragma: no cover - _schema_change_kind already filtered
            raise ValidationError("`changes[%d].action` = %r is not supported" % (index, kind))
    return changes, kinds


def _cause_chain(exc):
    """Yield an exception followed by its __cause__/__context__ chain (cycle-safe)."""
    seen = set()
    node = exc
    while node is not None and id(node) not in seen:
        seen.add(id(node))
        yield node
        node = node.__cause__ or node.__context__


def _is_schema_lookup_error(exc):
    """True for pypaimon catalog exceptions meaning "that column/table doesn't exist".

    pypaimon raises ``ColumnNotExistException`` (and friends) for a change that
    names a column the table does not have; the caller has to fix the change
    list, so these map onto ValidationError. Matched by class-name suffix so the
    check keeps working if pypaimon moves the module.
    """
    name = type(exc).__name__
    return name.endswith("NotExistException") or name.endswith("AlreadyExistException")


def _alter_failure(identifier_label, exc):
    """Translate a pypaimon alter failure, keeping its inner cause as the error class.

    pypaimon's catalog wraps every alter failure in ``RuntimeError("Failed to alter
    table ...: <cause>")`` (mirroring the Java catalog). The original cause still
    tells us whether the caller must change the change list (ValueError,
    NotImplementedError, catalog lookup errors) or whether the lake operation
    itself failed.
    """
    for cause in _cause_chain(exc):
        if isinstance(cause, NotImplementedError):
            return UnsupportedError(_short_message(cause))
        if isinstance(cause, ValueError) or _is_schema_lookup_error(cause):
            return ValidationError(
                "pypaimon rejected the schema change: %s" % _short_message(cause)
            )
    return _paimon_failure("cannot alter table %r" % identifier_label, exc)


def op_alter_table(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    # Load first so a missing table reports "does not exist" instead of a
    # schema-manager failure.
    _get_table(catalog, identifier_label, identifier_label)
    changes, kinds = _build_schema_changes(request)
    try:
        catalog.alter_table(identifier_label, changes)
    except RunnerError:
        raise
    except Exception as exc:
        raise _alter_failure(identifier_label, exc)

    table = _get_table(catalog, identifier_label, identifier_label)
    info = _table_info(table, identifier_label)
    schema = getattr(table, "table_schema", None)
    info["schemaId"] = getattr(schema, "id", None)
    info["appliedChanges"] = len(changes)
    info["changeActions"] = kinds
    return info


def op_create_table(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    ignore_if_exists = _as_bool(
        request.get("ignoreIfExists"), "ignoreIfExists", default=False
    )
    field_ids = [0]
    fields = _columns_from_request(request, field_ids)
    partition_keys = request.get("partitionKeys") or []
    primary_keys = request.get("primaryKeys") or []
    if not isinstance(partition_keys, list) or not all(
        isinstance(item, str) for item in partition_keys
    ):
        raise ValidationError("`partitionKeys` must be an array of column names")
    if not isinstance(primary_keys, list) or not all(
        isinstance(item, str) for item in primary_keys
    ):
        raise ValidationError("`primaryKeys` must be an array of column names")
    options = _string_options(request.get("options"), "options")
    schema = _build_schema(fields, partition_keys, primary_keys, options)

    existing, exists = _try_get_table(catalog, identifier_label)
    try:
        catalog.create_table(identifier_label, schema, ignore_if_exists)
    except Exception as exc:
        if _is_already_exist(exc):
            if ignore_if_exists:
                return {"identifier": identifier_label, "created": False}
            raise PaimonError("table %r already exists" % identifier_label)
        raise _paimon_failure("cannot create table %r" % identifier_label, exc)
    return {"identifier": identifier_label, "created": not exists}


def op_drop_table(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    ignore_if_not_exists = _as_bool(
        request.get("ignoreIfNotExists"), "ignoreIfNotExists", default=False
    )
    _, exists = _try_get_table(catalog, identifier_label)
    try:
        catalog.drop_table(identifier_label, ignore_if_not_exists)
    except Exception as exc:
        if _is_not_exist(exc) and ignore_if_not_exists:
            return {"identifier": identifier_label, "dropped": False}
        raise _paimon_failure("cannot drop table %r" % identifier_label, exc)
    return {"identifier": identifier_label, "dropped": exists}


def _table_for_time_travel(table, snapshot):
    if snapshot is None:
        return table
    snapshot_id = _as_int(snapshot, "snapshot", minimum=0)
    copy = _require_attr(
        table,
        "copy",
        "time travel reads require a pypaimon release exposing Table.copy()",
    )
    try:
        return copy({"scan.snapshot-id": str(snapshot_id)})
    except Exception as exc:
        raise PaimonError(
            "cannot open snapshot %d of the table: %s"
            % (snapshot_id, _short_message(exc))
        )


def op_read(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    table = _get_table(catalog, identifier_label, identifier_label)

    projection = _normalize_projection(table, request.get("projection"))
    filter_spec = request.get("filter")
    pushdown_possible = False
    predicate = None
    filter_fields = []
    if filter_spec is not None:
        _validate_filter_node(filter_spec, table)
        filter_fields = _filter_fields(filter_spec)
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate, pushdown_possible = _build_predicate(
            filter_spec, table, predicate_builder, _table_field_types(table)
        )

    snapshot = request.get("snapshot")
    if snapshot is not None:
        table = _table_for_time_travel(table, snapshot)

    requested_limit = _as_int(request.get("limit"), "limit", default=None, minimum=0)
    limit = HARD_ROW_CAP if requested_limit is None else min(requested_limit, HARD_ROW_CAP)

    post_filtered = False
    rows = []
    plan_snapshot_id = None
    if predicate is not None and pushdown_possible:
        try:
            rows, plan = _read_batch_rows(
                table, predicate, projection, limit + 1
            )
            plan_snapshot_id = getattr(plan, "snapshot_id", None)
        except Exception:
            # Unsupported pushdown (constants, column types, ...) degrades to
            # a plain scan plus a pyarrow-backed post filter. Real storage
            # failures (bad snapshot, unreadable files) surface below.
            predicate = None
            pushdown_possible = False
            rows = []
    try:
        if predicate is None or not pushdown_possible:
            post_filtered = filter_spec is not None
            rows, plan = _read_streaming_rows(
                table,
                None,
                projection,
                limit + 1,
                extra_scan_columns=filter_fields if post_filtered else None,
            )
            plan_snapshot_id = getattr(plan, "snapshot_id", None)
            if post_filtered:
                rows = [row for row in rows if _row_matches_filter(filter_spec, row)]
    except (ValidationError, UnsupportedError):
        raise
    except Exception as exc:
        raise PaimonError(
            "cannot read table %r: %s"
            % (identifier_label, _short_message(exc))
        )

    truncated = len(rows) > limit
    if truncated:
        rows = rows[:limit]
    if post_filtered:
        rows = [_select_columns(row, projection or list(table.field_names)) for row in rows]

    output_columns = projection or list(table.field_names)
    field_by_name = {
        field.name: field for field in table.table_schema.fields
    }
    columns = [
        {
            "name": name,
            "type": _type_string(field_by_name[name].type)
            if name in field_by_name
            else "STRING",
        }
        for name in output_columns
    ]

    if plan_snapshot_id is None:
        plan_snapshot_id = _latest_snapshot_id(table)
    result = {
        "columns": columns,
        "rows": rows,
        "rowCount": len(rows),
        "truncated": truncated,
        "snapshotId": None if plan_snapshot_id is None else int(plan_snapshot_id),
    }
    if post_filtered:
        result["postFiltered"] = True
    return result


def _filter_fields(node):
    if node["op"] in ("and", "or", "not"):
        fields = []
        for child in node["children"]:
            for name in _filter_fields(child):
                if name not in fields:
                    fields.append(name)
        return fields
    return [node["field"]]


# ---------------------------------------------------------------------------
# Aggregate helpers
# ---------------------------------------------------------------------------

_AGGREGATE_ALIASES = {
    "count_distinct": "countDistinct",
    "countdistinct": "countDistinct",
    "distinct_count": "countDistinct",
    "distinct": "countDistinct",
    "mean": "avg",
    "average": "avg",
}

_NUMERIC_BASE_TYPES = (
    "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL",
)
_INTEGER_BASE_TYPES = ("TINYINT", "SMALLINT", "INT", "BIGINT")


def _base_type_name(type_string):
    """`DECIMAL(10,2)` -> `DECIMAL`, `ARRAY<...>` -> `ARRAY`."""
    text = str(type_string or "").strip().upper()
    cut = len(text)
    for marker in ("(", "<"):
        index = text.find(marker)
        if index != -1:
            cut = min(cut, index)
    return text[:cut]


def _is_numeric_type(type_string):
    return _base_type_name(type_string) in _NUMERIC_BASE_TYPES


def _normalize_group_by(request, table):
    raw = request.get("groupBy")
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValidationError("`groupBy` must be an array of column names")
    names = []
    for index, name in enumerate(raw):
        name = _as_str(name, "groupBy[%d]" % index).strip()
        if name not in table.field_names:
            raise ValidationError(
                "`groupBy[%d]` %r is not a column of the table (columns: %s)"
                % (index, name, list(table.field_names))
            )
        if name not in names:
            names.append(name)
    return names


def _normalize_aggregations(request, table, field_types):
    """Validate `aggregations` and return `[{"op","field","as"}]`."""
    specs = request.get("aggregations")
    if not isinstance(specs, list) or not specs:
        raise ValidationError(
            "`aggregations` must be a non-empty array, such as [{\"op\":\"count\"}] "
            "or [{\"op\":\"sum\",\"field\":\"amount\",\"as\":\"total\"}]"
        )
    if len(specs) > 40:
        raise ValidationError("`aggregations` accepts at most 40 entries per call")
    normalized = []
    aliases = set()
    for index, spec in enumerate(specs):
        if not isinstance(spec, dict):
            raise ValidationError("`aggregations[%d]` must be an object" % index)
        raw_op = _as_str(spec.get("op"), "aggregations[%d].op" % index).strip()
        op = _AGGREGATE_ALIASES.get(raw_op.lower(), raw_op)
        if op not in AGGREGATE_OPS:
            raise ValidationError(
                "`aggregations[%d].op` %r is not supported; use one of %s"
                % (index, raw_op, list(AGGREGATE_OPS))
            )
        field = spec.get("field")
        if op == "count" and (field is None or field == "*"):
            field = None
        else:
            field = _as_str(field, "aggregations[%d].field" % index).strip()
            if field not in table.field_names:
                raise ValidationError(
                    "`aggregations[%d].field` %r is not a column of the table "
                    "(columns: %s)" % (index, field, list(table.field_names))
                )
            if op in ("sum", "avg") and not _is_numeric_type(field_types[field]):
                raise ValidationError(
                    "`aggregations[%d]` applies %s to %r, which is %s; "
                    "sum/avg need a numeric column"
                    % (index, op, field, field_types[field])
                )
        alias = spec.get("as")
        if alias is not None:
            alias = _as_str(alias, "aggregations[%d].as" % index).strip()
        else:
            alias = "count" if field is None else "%s_%s" % (op, field)
        if alias in aliases:
            raise ValidationError(
                "`aggregations[%d].as` %r is used twice; give every aggregate "
                "a unique alias" % (index, alias)
            )
        aliases.add(alias)
        normalized.append({"op": op, "field": field, "as": alias})
    return normalized


def _normalize_order_by(request, group_by, aggregations):
    """Validate `orderBy` against the group keys and aggregate aliases."""
    raw = request.get("orderBy")
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValidationError("`orderBy` must be an object, such as {\"field\":\"count\",\"direction\":\"desc\"}")
    field = _as_str(raw.get("field"), "orderBy.field").strip()
    known = list(group_by) + [agg["as"] for agg in aggregations]
    if field not in known:
        raise ValidationError(
            "`orderBy.field` %r must be one of the grouped columns or aggregate "
            "aliases (%s)" % (field, known)
        )
    direction = raw.get("direction", "desc")
    direction = _as_str(direction, "orderBy.direction").strip().lower()
    if direction not in ("asc", "desc"):
        raise ValidationError("`orderBy.direction` must be \"asc\" or \"desc\"")
    return {"field": field, "direction": direction}


def _sql_decimal_text(value):
    """Render a Decimal without scientific notation."""
    try:
        return format(value, "f")
    except (TypeError, ValueError):
        return str(value)


def _float_summary(value):
    """Trim binary floating-point noise from a DOUBLE/FLOAT sum or average."""
    if isinstance(value, float):
        return round(value, 6)
    return value


def _comparable_value(value, type_string):
    """Comparison key that keeps DECIMAL exact and everything else as stored."""
    if _base_type_name(type_string) == "DECIMAL":
        try:
            return decimal.Decimal(str(value))
        except (ValueError, TypeError):
            raise UnsupportedError(
                "cannot aggregate DECIMAL value %r" % (value,)
            )
    return value


def _numeric_value(value, type_string, identifier_label, field):
    if _base_type_name(type_string) == "DECIMAL":
        try:
            return decimal.Decimal(str(value))
        except (ValueError, TypeError):
            raise UnsupportedError(
                "cannot sum/avg DECIMAL column %r of %r: value %r is not numeric"
                % (field, identifier_label, value)
            )
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    try:
        return float(value)
    except (TypeError, ValueError):
        raise UnsupportedError(
            "cannot sum/avg column %r of %r: value %r is not numeric"
            % (field, identifier_label, value)
        )


def _hashable_value(value):
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True, ensure_ascii=False, default=str)
    return value


def _new_aggregate_state(agg):
    return {
        "count": 0,
        "sum": None,
        "distinct": set() if agg["op"] == "countDistinct" else None,
        "min": None,
        "max": None,
    }


def _accumulate_aggregate(state, agg, row, field_types, identifier_label):
    op = agg["op"]
    field = agg["field"]
    value = None if field is None else row.get(field)
    if op == "count":
        if field is None or value is not None:
            state["count"] += 1
        return
    if value is None:
        return
    state["count"] += 1
    if op == "countDistinct":
        state["distinct"].add(_hashable_value(value))
    elif op in ("sum", "avg"):
        number = _numeric_value(
            value, field_types[field], identifier_label, field
        )
        state["sum"] = number if state["sum"] is None else state["sum"] + number
    elif op in ("min", "max"):
        candidate = _comparable_value(value, field_types[field])
        current = state["min"] if op == "min" else state["max"]
        if current is None or (candidate < current if op == "min" else candidate > current):
            state["min" if op == "min" else "max"] = candidate


def _aggregate_value(state, agg):
    op = agg["op"]
    if op == "count":
        return state["count"]
    if op == "countDistinct":
        return len(state["distinct"])
    if op == "sum":
        total = state["sum"]
        if total is None:
            return None
        return _sql_decimal_text(total) if isinstance(total, decimal.Decimal) else _float_summary(total)
    if op == "avg":
        if state["count"] == 0 or state["sum"] is None:
            return None
        average = state["sum"] / state["count"]
        return _sql_decimal_text(average) if isinstance(average, decimal.Decimal) else _float_summary(average)
    if op in ("min", "max"):
        value = state["min"] if op == "min" else state["max"]
        return _sql_decimal_text(value) if isinstance(value, decimal.Decimal) else value
    raise UnsupportedError("aggregate op %r is not implemented" % op)


def _aggregate_type(agg, field_types):
    op = agg["op"]
    if op in ("count", "countDistinct"):
        return "BIGINT"
    base_type = field_types[agg["field"]]
    base_name = _base_type_name(base_type)
    if op == "avg":
        return "DECIMAL(38,18)" if base_name == "DECIMAL" else "DOUBLE"
    if op == "sum":
        if base_name == "DECIMAL":
            return "DECIMAL(38,18)"
        if base_name in _INTEGER_BASE_TYPES:
            return "BIGINT"
        return base_type
    return base_type


def _sorted_values_key(values):
    """Sort key placing NULLs last; values inside one column share a type."""
    return tuple((True, "") if value is None else (False, value) for value in values)


def _open_filtered_scan(table, filter_spec, projection, force_post_filter=False):
    """Plan one scan, pushing the filter down when pypaimon can.

    Returns ``(post_filtered, plan, batches)`` where ``batches`` yields lists of
    decoded row dicts.
    """
    predicate = None
    pushdown_possible = False
    filter_fields = []
    if filter_spec is not None:
        _validate_filter_node(filter_spec, table)
        filter_fields = _filter_fields(filter_spec)
        if not force_post_filter:
            predicate_builder = table.new_read_builder().new_predicate_builder()
            predicate, pushdown_possible = _build_predicate(
                filter_spec, table, predicate_builder, _table_field_types(table)
            )
    post_filtered = filter_spec is not None and not pushdown_possible
    read_builder = table.new_read_builder()
    if predicate is not None and pushdown_possible:
        read_builder = read_builder.with_filter(predicate)
    project_pushdown = projection is not None and (
        predicate is None or _can_push_filter_with_projection()
    )
    scan_columns = None
    if project_pushdown:
        scan_columns = list(projection)
        if post_filtered:
            for name in filter_fields:
                if name not in scan_columns:
                    scan_columns.append(name)
        read_builder = read_builder.with_projection(scan_columns)
    plan = read_builder.new_scan().plan()
    table_read = read_builder.new_read()
    reader = table_read.to_arrow_batch_reader(plan.splits())
    output_columns = scan_columns or list(table.field_names)

    def batches():
        try:
            for batch in reader:
                if batch.num_rows == 0:
                    continue
                decoded = _decode_batch(batch, output_columns)
                if post_filtered:
                    decoded = [
                        row for row in decoded if _row_matches_filter(filter_spec, row)
                    ]
                if decoded:
                    yield decoded
        finally:
            close = getattr(reader, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    pass

    return post_filtered, plan, batches()


def op_aggregate(request):
    """Count, sum, avg, min, max and countDistinct, optionally grouped.

    The result is the same shape as a `read` (columns + rows) so a model can
    answer "how many / how much per day" without leaving the tool surface.
    """
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    table = _get_table(catalog, identifier_label, identifier_label)

    snapshot = request.get("snapshot")
    if snapshot is not None:
        table = _table_for_time_travel(table, snapshot)

    # Aggregate typing and column metadata come from the Paimon schema, not the
    # pyarrow schema: "INT" and "TIMESTAMP(3)" are what the contract speaks.
    field_types = {
        field.name: _type_string(field.type) for field in table.table_schema.fields
    }
    group_by = _normalize_group_by(request, table)
    aggregations = _normalize_aggregations(request, table, field_types)
    order_by = _normalize_order_by(request, group_by, aggregations)
    filter_spec = request.get("filter")
    if filter_spec is not None:
        _validate_filter_node(filter_spec, table)

    needed = list(group_by)
    for agg in aggregations:
        field = agg["field"]
        if field is not None and field not in needed:
            needed.append(field)
    # A bare count(*) still needs one column to scan: never ask for an empty
    # projection, which pypaimon rejects.
    projection = needed or [table.field_names[0]]

    requested_limit = _as_int(request.get("limit"), "limit", default=None, minimum=0)
    group_limit = (
        DEFAULT_AGGREGATE_LIMIT
        if requested_limit is None
        else min(requested_limit, HARD_AGGREGATE_LIMIT)
    )
    group_limit = max(group_limit, 1)

    def accumulate(post_filtered, batches):
        groups = {}
        order = []
        scanned = 0
        exceeding = None
        for decoded in batches:
            for row in decoded:
                scanned += 1
                if scanned > AGGREGATE_SCAN_CAP:
                    exceeding = scanned
                    break
                key_values = tuple(row.get(name) for name in group_by)
                key = tuple(_hashable_value(value) for value in key_values)
                state = groups.get(key)
                if state is None:
                    state = {
                        "values": key_values,
                        "rows": 0,
                        "aggs": [_new_aggregate_state(agg) for agg in aggregations],
                    }
                    groups[key] = state
                    order.append(key)
                state["rows"] += 1
                for index, agg in enumerate(aggregations):
                    _accumulate_aggregate(
                        state["aggs"][index], agg, row, field_types, identifier_label
                    )
            if exceeding is not None:
                break
        if exceeding is not None:
            raise UnsupportedError(
                "aggregate scanned more than %d rows of %r; narrow it with a "
                "filter (for example one partition) and retry"
                % (AGGREGATE_SCAN_CAP, identifier_label)
            )
        return groups, order, scanned

    post_filtered = False
    plan = None
    batches = None
    try:
        post_filtered, plan, batches = _open_filtered_scan(
            table, filter_spec, projection
        )
        groups, order, scanned = accumulate(post_filtered, batches)
    except (ValidationError, UnsupportedError):
        raise
    except Exception:
        # A pushed-down predicate that pypaimon cannot serve (constants, exotic
        # column types) degrades to a plain scan plus a pyarrow post filter,
        # exactly like `read`.
        if filter_spec is None:
            raise PaimonError(
                "cannot aggregate table %r" % identifier_label
            )
        try:
            post_filtered, plan, batches = _open_filtered_scan(
                table, filter_spec, projection, force_post_filter=True
            )
            groups, order, scanned = accumulate(post_filtered, batches)
        except (ValidationError, UnsupportedError):
            raise
        except Exception as exc:
            raise PaimonError(
                "cannot aggregate table %r: %s"
                % (identifier_label, _short_message(exc))
            )

    plan_snapshot_id = getattr(plan, "snapshot_id", None)
    if plan_snapshot_id is None:
        plan_snapshot_id = _latest_snapshot_id(table)

    def build_row(state):
        row = {}
        for index, name in enumerate(group_by):
            row[name] = state["values"][index]
        for index, agg in enumerate(aggregations):
            row[agg["as"]] = _aggregate_value(state["aggs"][index], agg)
        return row

    def sortable(value, type_string):
        if value is None:
            return None
        return _comparable_value(value, type_string)

    def group_sort_key(state):
        return _sorted_values_key(
            tuple(
                sortable(state["values"][index], field_types[name])
                for index, name in enumerate(group_by)
            )
        )

    states = [groups[key] for key in order]
    if order_by is None:
        try:
            states.sort(key=group_sort_key)
        except TypeError:
            pass  # heterogeneous keys (ROW/ARRAY): keep first-seen order
    else:
        field_index = {name: index for index, name in enumerate(group_by)}
        agg_index = {agg["as"]: index for index, agg in enumerate(aggregations)}

        def order_value(state):
            name = order_by["field"]
            if name in field_index:
                index = field_index[name]
                return sortable(state["values"][index], field_types[name])
            index = agg_index[name]
            agg = aggregations[index]
            value = _aggregate_value(state["aggs"][index], agg)
            if agg["field"] is None:
                return value
            return sortable(value, field_types[agg["field"]])

        try:
            states.sort(
                key=lambda state: _sorted_values_key((order_value(state),)),
                reverse=order_by["direction"] == "desc",
            )
        except TypeError:
            pass

    output_rows = [build_row(state) for state in states]
    truncated = len(output_rows) > group_limit
    if truncated:
        output_rows = output_rows[:group_limit]

    columns = [
        {"name": name, "type": field_types[name]} for name in group_by
    ]
    for agg in aggregations:
        columns.append({"name": agg["as"], "type": _aggregate_type(agg, field_types)})

    result = {
        "groupBy": group_by,
        "aggregations": [
            {"op": agg["op"], "field": agg["field"], "as": agg["as"]}
            for agg in aggregations
        ],
        "columns": columns,
        "rows": output_rows,
        "rowCount": len(output_rows),
        "totalGroups": len(states),
        "truncated": truncated,
        "scannedRows": scanned,
        "snapshotId": None if plan_snapshot_id is None else int(plan_snapshot_id),
    }
    if post_filtered:
        result["postFiltered"] = True
    return result


def _infer_type_string(value):
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "BIGINT"
    if isinstance(value, float):
        return "DOUBLE"
    if isinstance(value, str):
        return "STRING"
    if isinstance(value, decimal.Decimal):
        exponent = value.as_tuple().exponent
        scale = -exponent if isinstance(exponent, int) and exponent < 0 else 0
        return "DECIMAL(38,%d)" % min(scale, 38)
    if isinstance(value, (list, tuple)):
        element_type = "STRING"
        for item in value:
            if item is not None:
                element_type = _infer_type_string(item)
                break
        return "ARRAY<%s>" % element_type
    if isinstance(value, dict):
        parts = []
        for key, item in value.items():
            parts.append("%s %s" % (key, _infer_type_string(item)))
        return "ROW<%s>" % ", ".join(parts)
    return "STRING"


def _create_table_from_rows(catalog, identifier_label, rows, create_options):
    _require_pypaimon()
    create_options = dict(create_options or {})
    primary_keys = create_options.pop("primaryKeys", None) or []
    partition_keys = create_options.pop("partitionKeys", None) or []
    comment = create_options.pop("comment", None)
    if not isinstance(primary_keys, list) or not all(
        isinstance(item, str) for item in primary_keys
    ):
        raise ValidationError("`createOptions.primaryKeys` must be an array of column names")
    if not isinstance(partition_keys, list) or not all(
        isinstance(item, str) for item in partition_keys
    ):
        raise ValidationError(
            "`createOptions.partitionKeys` must be an array of column names"
        )
    if not rows:
        raise ValidationError(
            "`createIfMissing` needs at least one row to infer the table schema"
        )
    first_row = rows[0]
    if not isinstance(first_row, dict) or not first_row:
        raise ValidationError(
            "`createIfMissing` needs object rows to infer the table schema"
        )
    field_ids = [0]
    fields = []
    for name, value in first_row.items():
        if not isinstance(name, str) or not name.strip():
            raise ValidationError("row keys must be non-empty column names")
        data_type = _parse_type_string(_infer_type_string(value), field_ids)
        field_id = field_ids[0]
        field_ids[0] += 1
        fields.append(_make_data_field(field_id, name, data_type, None))
    options = _string_options(create_options, "createOptions")
    schema = _build_schema(fields, partition_keys, primary_keys, options)
    try:
        catalog.create_table(identifier_label, schema, True)
    except Exception as exc:
        raise _paimon_failure(
            "cannot create table %r from the first row" % identifier_label, exc
        )


def _static_overwrite_table(table):
    """Return a table view whose overwrites replace exactly what they target.

    pypaimon 2.1.0 defaults ``dynamic-partition-overwrite`` to true, which
    turns a "whole table" overwrite on a partitioned table into a
    dynamic-partition overwrite (only the partitions present in the new data
    are replaced).  Forcing it off restores literal overwrite semantics: an
    empty static partition spec means the whole table, and an explicit
    partition spec means exactly that partition.
    """
    if not (table.table_schema.partition_keys or []):
        return table
    copy = getattr(table, "copy", None)
    if not callable(copy):
        return table
    try:
        return copy({"dynamic-partition-overwrite": "false"})
    except Exception:
        return table


def _typed_overwrite_partition(table, overwrite_partition):
    partition_keys = list(table.table_schema.partition_keys or [])
    if not partition_keys:
        raise ValidationError(
            "`overwritePartition` requires a table with partition keys"
        )
    unknown = [key for key in overwrite_partition if key not in partition_keys]
    if unknown:
        raise ValidationError(
            "`overwritePartition` has non-partition column(s) %s; partition keys "
            "are %s" % (sorted(unknown), partition_keys)
        )
    missing = [key for key in partition_keys if key not in overwrite_partition]
    if missing:
        raise ValidationError(
            "`overwritePartition` is missing partition key(s) %s" % (missing,)
        )
    field_types = _table_field_types(table)
    return {
        key: _literal_for_field(overwrite_partition[key], field_types[key], key)
        for key in partition_keys
    }


def _fill_overwrite_partition(rows, table, overwrite_partition):
    """Fill/validate the partition columns of the rows being written."""
    partition_keys = list(table.table_schema.partition_keys or [])
    if not partition_keys:
        return rows
    filled = []
    for index, row in enumerate(rows):
        updated = dict(row)
        for key in partition_keys:
            value = overwrite_partition[key]
            if key not in updated or updated[key] is None:
                updated[key] = _json_safe(value)
            elif not _values_equal(updated[key], _json_safe(value)):
                raise ValidationError(
                    "rows[%d].%s=%r does not match overwritePartition.%s=%r"
                    % (index, key, updated[key], key, _json_safe(value))
                )
        filled.append(updated)
    return filled


def _clear_table_data(table, overwrite_partition):
    """Empty overwrite: clear the whole table or one partition."""
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    try:
        if overwrite_partition is not None:
            truncate_partitions = _require_attr(
                commit,
                "truncate_partitions",
                "empty partition overwrite needs TableCommit.truncate_partitions",
            )
            truncate_partitions([overwrite_partition])
        else:
            truncate_table = _require_attr(
                commit,
                "truncate_table",
                "empty table overwrite needs TableCommit.truncate_table",
            )
            truncate_table()
    except (ValidationError, UnsupportedError):
        raise
    except Exception as exc:
        raise _paimon_failure("cannot clear the overwritten data", exc)
    finally:
        commit.close()


def op_write(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    rows = request.get("rows")
    if not isinstance(rows, list):
        raise ValidationError("`rows` must be an array of objects")
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            raise ValidationError("`rows[%d]` must be an object" % index)
    mode = request.get("mode", "append")
    if mode not in ("append", "overwrite"):
        raise ValidationError("`mode` must be \"append\" or \"overwrite\"")
    create_if_missing = _as_bool(
        request.get("createIfMissing"), "createIfMissing", default=False
    )
    raw_overwrite_partition = request.get("overwritePartition")
    if raw_overwrite_partition is not None:
        if not isinstance(raw_overwrite_partition, dict) or not raw_overwrite_partition:
            raise ValidationError(
                "`overwritePartition` must be a non-empty object of partition values"
            )
        raw_overwrite_partition = dict(raw_overwrite_partition)

    table, exists = _try_get_table(catalog, identifier_label)
    if not exists:
        if not create_if_missing:
            raise PaimonError("table %r does not exist" % identifier_label)
        create_options = request.get("createOptions")
        _create_table_from_rows(
            catalog, identifier_label, rows, _as_object(create_options, "createOptions")
        )
        table = _get_table(catalog, identifier_label, identifier_label)

    overwrite_partition = None
    if raw_overwrite_partition is not None:
        if mode != "overwrite":
            raise ValidationError(
                "`overwritePartition` is only valid with mode=\"overwrite\""
            )
        overwrite_partition = _typed_overwrite_partition(
            table, raw_overwrite_partition
        )
        rows = _fill_overwrite_partition(rows, table, raw_overwrite_partition)

    work_table = _static_overwrite_table(table) if mode == "overwrite" else table
    rowkind_field = _table_options_dict(table).get("rowkind.field")
    rowkind_default = None
    if rowkind_field and rowkind_field in table.field_names:
        rowkind_default = (rowkind_field, "+I")
    arrow_table = _rows_to_arrow(table, rows, rowkind_default=rowkind_default)

    if mode == "overwrite" and not rows:
        _clear_table_data(work_table, overwrite_partition)
        return {
            "identifier": identifier_label,
            "snapshotId": _latest_snapshot_id(table),
            "rowCount": 0,
            "mode": mode,
        }

    builder = work_table.new_batch_write_builder()
    if mode == "overwrite":
        overwrite = _require_attr(
            builder, "overwrite", "overwrite mode needs WriteBuilder.overwrite()"
        )
        if overwrite_partition is None:
            builder = overwrite()
        else:
            builder = overwrite(overwrite_partition)
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        writer.write_arrow(arrow_table)
        messages = writer.prepare_commit()
        if messages:
            commit.commit(messages)
    except (ValidationError, UnsupportedError):
        raise
    except Exception as exc:
        raise _paimon_failure("cannot write to table %r" % identifier_label, exc)
    finally:
        try:
            writer.close()
        finally:
            commit.close()
    return {
        "identifier": identifier_label,
        "snapshotId": _latest_snapshot_id(table),
        "rowCount": len(rows),
        "mode": mode,
    }


def op_truncate(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    table = _get_table(catalog, identifier_label, identifier_label)
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    try:
        truncate_table = _require_attr(
            commit,
            "truncate_table",
            "truncate needs pypaimon >= 1.3 / TableCommit.truncate_table()",
        )
        truncate_table()
    except (ValidationError, UnsupportedError):
        raise
    except Exception as exc:
        raise _paimon_failure("cannot truncate table %r" % identifier_label, exc)
    finally:
        commit.close()
    return {
        "identifier": identifier_label,
        "snapshotId": _latest_snapshot_id(table),
    }


def op_list_snapshots(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    table = _get_table(catalog, identifier_label, identifier_label)
    limit = _as_int(
        request.get("limit"),
        "limit",
        default=DEFAULT_SNAPSHOT_LIMIT,
        minimum=1,
        maximum=HARD_SNAPSHOT_CAP,
    )
    snapshots = _list_snapshot_objects(table, limit)
    summaries = [_snapshot_summary(snapshot) for snapshot in snapshots]
    summaries.sort(key=lambda item: item["id"], reverse=True)
    return {"snapshots": summaries[:limit]}


# ---------------------------------------------------------------------------
# Delete
# ---------------------------------------------------------------------------


def _primary_keys(table, identifier_label):
    primary_keys = list(table.table_schema.primary_keys or [])
    if not primary_keys:
        raise UnsupportedError(
            "delete requires a primary-key table; use overwrite for append tables"
        )
    return primary_keys


def _key_tuple(row, primary_keys):
    return tuple(_freeze(row.get(name)) for name in primary_keys)


def _freeze(value):
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, dict):
        return tuple(sorted((key, _freeze(item)) for key, item in value.items()))
    return value


def _validate_delete_keys(keys, primary_keys, index):
    if not isinstance(keys, list):
        raise ValidationError("`keys` must be an array of objects")
    result = []
    for position, key in enumerate(keys):
        if not isinstance(key, dict):
            raise ValidationError("`keys[%d]` must be an object" % position)
        missing = [name for name in primary_keys if name not in key]
        if missing:
            raise ValidationError(
                "`keys[%d]` is missing primary key column(s) %s" % (position, missing)
            )
        # Rows may carry more than the key columns (e.g. a full row captured by
        # the caller); extra columns are ignored, only keys are used.
        result.append({name: key[name] for name in primary_keys})
    return result


def _keys_predicate(table, key_rows, primary_keys):
    """Build OR(AND(eq(pk, value)...)) for the given keys, or None."""
    try:
        predicate_builder = table.new_read_builder().new_predicate_builder()
        field_types = _table_field_types(table)
        parts = []
        for key in key_rows:
            predicates = []
            for name in primary_keys:
                literal = _literal_for_field(
                    key.get(name), field_types[name], name
                )
                predicates.append(predicate_builder.equal(name, literal))
            if len(predicates) == 1:
                parts.append(predicates[0])
            else:
                parts.append(predicate_builder.and_predicates(predicates))
        if len(parts) == 1:
            return parts[0]
        return predicate_builder.or_predicates(parts)
    except Exception:
        return None


def _write_rowkind_tombstones(table, existing_rows, primary_keys, rowkind_field):
    """Delete primary-key rows by writing the configured `rowkind.field` = "-D"."""
    relaxed_schema = _table_pa_schema(table, relax_nullable=True)
    names = list(relaxed_schema.names)
    import pyarrow as pa

    converted = []
    for existing in existing_rows:
        values = {}
        for name in names:
            field = relaxed_schema.field(name)
            if name == rowkind_field:
                values[name] = "-D"
            else:
                values[name] = _json_to_arrow_value(
                    existing.get(name), field.type, name
                )
        converted.append(values)
    arrow_table = pa.Table.from_pylist(converted, schema=relaxed_schema)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        writer.write_arrow(arrow_table)
        messages = writer.prepare_commit()
        if messages:
            commit.commit(messages)
    finally:
        try:
            writer.close()
        finally:
            commit.close()


def _rewrite_without_keys(table, deleted_keys, primary_keys):
    """Fallback delete for pypaimon releases without a tombstone write path.

    Reads the whole table and overwrites it with the surviving rows.  This is
    the only correct delete available on pypaimon 2.1.0 for primary-key tables
    that do not configure ``rowkind.field`` (2.1.0 only accepts delete row
    kinds through that option; a ``_VALUE_KIND`` column is ignored).

    The surviving rows are filtered on the Arrow table itself so the rewrite
    round-trips every Arrow type losslessly (no FLOAT NaN / TIMESTAMP ns /
    DECIMAL / MAP re-encoding).
    """
    import pyarrow as pa

    read_builder = table.new_read_builder()
    plan = read_builder.new_scan().plan()
    arrow_table = read_builder.new_read().to_arrow(plan.splits())
    available = list(arrow_table.schema.names)
    user_columns = [name for name in table.field_names if name in available]
    if arrow_table.num_rows and len(user_columns) != len(table.field_names):
        raise PaimonError(
            "cannot rewrite table %r: read schema %s does not cover the table "
            "columns" % (getattr(table, "identifier", "?"), available)
        )
    if arrow_table.num_rows:
        key_columns = {}
        for name in primary_keys:
            index = arrow_table.schema.get_field_index(name)
            if index < 0:
                raise PaimonError(
                    "cannot rewrite table: primary key column %r is missing from "
                    "the read schema %s" % (name, available)
                )
            pa_type = arrow_table.schema.field(index).type
            key_columns[name] = [
                _freeze(_arrow_value_to_json(value, pa_type))
                for value in arrow_table.column(index).to_pylist()
            ]
        keep_mask = [
            tuple(key_columns[name][row] for name in primary_keys)
            not in deleted_keys
            for row in range(arrow_table.num_rows)
        ]
        kept = arrow_table.filter(pa.array(keep_mask, type=pa.bool_()))
    else:
        kept = arrow_table
    if user_columns:
        kept = kept.select(user_columns)

    work_table = _static_overwrite_table(table)
    builder = work_table.new_batch_write_builder()
    if kept.num_rows == 0:
        commit = builder.new_commit()
        try:
            truncate_table = _require_attr(
                commit,
                "truncate_table",
                "rewrite delete needs TableCommit.truncate_table()",
            )
            truncate_table()
        finally:
            commit.close()
        return
    builder = builder.overwrite()
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        writer.write_arrow(kept)
        messages = writer.prepare_commit()
        if messages:
            commit.commit(messages)
    finally:
        try:
            writer.close()
        finally:
            commit.close()


def op_delete(request):
    catalog = _catalog(request)
    database, table_name = _parse_identifier(request.get("identifier"))
    identifier_label = "%s.%s" % (database, table_name)
    table = _get_table(catalog, identifier_label, identifier_label)
    primary_keys = _primary_keys(table, identifier_label)
    options = _table_options_dict(table)
    rowkind_field = options.get("rowkind.field")
    if rowkind_field is not None and rowkind_field not in table.field_names:
        rowkind_field = None

    keys = request.get("keys")
    filter_spec = request.get("filter")
    if keys is not None and filter_spec is not None:
        raise ValidationError("delete accepts either `keys` or `filter`, not both")
    if keys is None and filter_spec is None:
        raise ValidationError(
            "delete needs `keys` (primary-key objects) or `filter`"
        )
    limit = _as_int(
        request.get("limit"),
        "limit",
        default=DEFAULT_DELETE_LIMIT,
        minimum=1,
        maximum=HARD_DELETE_CAP,
    )

    if keys is not None:
        if len(keys) > HARD_DELETE_CAP:
            raise ValidationError(
                "delete accepts at most %d keys per call, got %d"
                % (HARD_DELETE_CAP, len(keys))
            )
        key_rows = _validate_delete_keys(keys, primary_keys, "keys")
    else:
        _validate_filter_node(filter_spec, table)
        predicate_builder = table.new_read_builder().new_predicate_builder()
        predicate, pushed = _build_predicate(
            filter_spec, table, predicate_builder, _table_field_types(table)
        )
        if pushed and predicate is not None:
            matched, _ = _read_batch_rows(
                table, predicate, list(primary_keys), limit
            )
        else:
            matched, _ = _read_streaming_rows(
                table,
                None,
                list(primary_keys),
                limit,
                extra_scan_columns=_filter_fields(filter_spec),
            )
            matched = [
                row for row in matched if _row_matches_filter(filter_spec, row)
            ]
        key_rows = [
            {name: row.get(name) for name in primary_keys} for row in matched
        ]

    if not key_rows:
        return {
            "identifier": identifier_label,
            "snapshotId": _latest_snapshot_id(table),
            "rowCount": 0,
        }

    # Resolve which of the requested keys currently exist; this both counts the
    # deleted rows and avoids writing tombstones for absent keys (pypaimon
    # 2.1.0 can materialise a DELETE with no previous row as a visible row).
    predicate = _keys_predicate(table, key_rows, primary_keys)
    if predicate is not None:
        try:
            existing_rows, _ = _read_batch_rows(table, predicate, None, None)
        except Exception:
            existing_rows = None
    else:
        existing_rows = None
    if existing_rows is None:
        field_types = _table_field_types(table)
        wanted = set()
        for key in key_rows:
            wanted.add(
                _freeze(
                    tuple(
                        _json_safe(
                            _literal_for_field(
                                key.get(name), field_types[name], name
                            )
                        )
                        for name in primary_keys
                    )
                )
            )
        all_rows, _ = _scan_all_rows(table, projection=list(table.field_names))
        existing_rows = [
            row
            for row in all_rows
            if _freeze(tuple(row.get(name) for name in primary_keys)) in wanted
        ]

    if not existing_rows:
        return {
            "identifier": identifier_label,
            "snapshotId": _latest_snapshot_id(table),
            "rowCount": 0,
        }

    can_write_tombstones = (
        rowkind_field is not None
        and (
            not table.table_schema.partition_keys
            or set(table.table_schema.partition_keys).issubset(set(primary_keys))
        )
    )
    try:
        if can_write_tombstones:
            _write_rowkind_tombstones(
                table, existing_rows, primary_keys, rowkind_field
            )
        else:
            deleted = {_key_tuple(row, primary_keys) for row in existing_rows}
            _rewrite_without_keys(table, deleted, primary_keys)
    except (ValidationError, UnsupportedError):
        raise
    except Exception as exc:
        raise _paimon_failure("cannot delete rows from %r" % identifier_label, exc)
    return {
        "identifier": identifier_label,
        "snapshotId": _latest_snapshot_id(table),
        "rowCount": len(existing_rows),
    }


# ---------------------------------------------------------------------------
# Dispatch / entry point
# ---------------------------------------------------------------------------

OPERATIONS = {
    "env": op_env,
    "list_databases": op_list_databases,
    "list_tables": op_list_tables,
    "create_database": op_create_database,
    "drop_database": op_drop_database,
    "get_table": op_get_table,
    "create_table": op_create_table,
    "alter_table": op_alter_table,
    "drop_table": op_drop_table,
    "read": op_read,
    "aggregate": op_aggregate,
    "write": op_write,
    "delete": op_delete,
    "truncate": op_truncate,
    "list_snapshots": op_list_snapshots,
}


def _read_request():
    try:
        raw = sys.stdin.read()
    except Exception as exc:
        raise ValidationError("cannot read the JSON request from stdin: %s" % exc)
    if raw is None or not raw.strip():
        raise ValidationError("stdin did not contain a JSON request object")
    try:
        request = json.loads(raw)
    except ValueError as exc:
        raise ValidationError("stdin is not valid JSON: %s" % _short_message(exc))
    if not isinstance(request, dict):
        raise ValidationError("the JSON request must be an object")
    return request


def _dispatch(request):
    op = request.get("op")
    if not isinstance(op, str) or not op.strip():
        raise ValidationError("`op` is required and must be a non-empty string")
    op = op.strip()
    handler = OPERATIONS.get(op)
    if handler is None:
        raise ValidationError(
            "unknown op %r; expected one of %s" % (op, sorted(OPERATIONS))
        )
    return handler(request)


def _write_envelope(envelope):
    line = json.dumps(envelope, ensure_ascii=False, default=_json_safe)
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


def main(argv=None):  # noqa: ARG001 - argv is intentionally ignored
    env = _envelope_env()
    try:
        request = _read_request()
        result = _dispatch(request)
        envelope = {"ok": True, "result": result, "env": env}
    except RunnerError as exc:
        envelope = {
            "ok": False,
            "error": {
                "type": exc.error_type,
                "message": exc.message,
                "traceback": exc.traceback_text or "",
            },
            "env": env,
        }
    except Exception as exc:  # pragma: no cover - defensive last resort
        envelope = {
            "ok": False,
            "error": {
                "type": ERROR_RUNTIME,
                "message": _short_message(exc),
                "traceback": traceback.format_exc(),
            },
            "env": env,
        }
    try:
        _write_envelope(envelope)
    except Exception as exc:  # cannot produce an envelope at all
        _log("failed to write the JSON envelope: %s" % exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
