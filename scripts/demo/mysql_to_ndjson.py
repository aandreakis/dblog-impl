#!/usr/bin/env python3
"""Demo: MySQL -> DBLog -> NDJSON file.

Port of the previous ``mysql_to_ndjson.sh``. Runs on Linux, macOS, and
Windows with a Docker daemon and Python 3.9+.

Invoke from the repository root:

    python scripts/demo/mysql_to_ndjson.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import lib  # noqa: E402  (path hack above)


DEMO_NAME = "mysql_to_ndjson"
SOURCE_ID = "mysql_ndjson_demo"
SOURCE_SCHEMA = "app"
SOURCE_TABLE_NAME = "sample_orders"
SOURCE_TABLE = f"{SOURCE_SCHEMA}.{SOURCE_TABLE_NAME}"


def _is_int_value(value: object, expected: int) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value == expected


def _require_row_fields(
    row: object,
    *,
    label: str,
    expected_id: int,
    expected_customer: str,
    expected_status: str,
) -> None:
    if not isinstance(row, dict):
        raise ValueError(f"{label} must be a JSON object, got {row!r}")
    if not _is_int_value(row.get("id"), expected_id):
        raise ValueError(f"{label}.id mismatch: expected {expected_id}, got {row.get('id')!r}")
    if row.get("customer_name") != expected_customer:
        raise ValueError(
            f"{label}.customer_name mismatch: expected {expected_customer!r}, "
            f"got {row.get('customer_name')!r}"
        )
    if row.get("status") != expected_status:
        raise ValueError(
            f"{label}.status mismatch: expected {expected_status!r}, got {row.get('status')!r}"
        )


def verify_ndjson_events(event_file: Path) -> list[dict]:
    """Parse and verify all NDJSON events for the live-only id=2 lifecycle."""
    raw_lines = [
        line for line in event_file.read_text(encoding="utf-8").splitlines() if line.strip()
    ]
    events: list[dict] = []
    for line_no, raw_line in enumerate(raw_lines, start=1):
        try:
            parsed = json.loads(raw_line)
        except json.JSONDecodeError as err:
            raise ValueError(
                f"NDJSON line {line_no} is not valid JSON: {err}"
            ) from err
        if not isinstance(parsed, dict):
            raise ValueError(
                f"NDJSON line {line_no} must be a JSON object, got {type(parsed).__name__}"
            )
        events.append(parsed)

    for idx, event in enumerate(events):
        pk = event.get("primaryKey")
        before = event.get("beforeRow")
        after = event.get("afterRow")
        if isinstance(pk, dict) and _is_int_value(pk.get("id"), 1):
            raise ValueError(f"Seed row id=1 must not be emitted (found at event {idx})")
        for row_label, row_obj in (("beforeRow", before), ("afterRow", after)):
            if isinstance(row_obj, dict) and (
                _is_int_value(row_obj.get("id"), 1)
                or row_obj.get("customer_name") == "seed-ndjson"
            ):
                raise ValueError(
                    f"Seed row id=1 must not be emitted (found in {row_label} at event {idx})"
                )

    if len(events) != 3:
        raise ValueError(f"Expected exactly 3 NDJSON events, got {len(events)}")

    expected_ops = ("INSERT", "UPDATE", "DELETE")
    for idx, (event, expected_op) in enumerate(zip(events, expected_ops)):
        table_id = event.get("tableId")
        if (
            not isinstance(table_id, dict)
            or table_id.get("databaseName") != SOURCE_ID
            or table_id.get("schemaName") != SOURCE_SCHEMA
            or table_id.get("tableName") != SOURCE_TABLE_NAME
        ):
            raise ValueError(
                f"Event {idx} tableId mismatch: expected "
                f"{SOURCE_ID}.{SOURCE_SCHEMA}.{SOURCE_TABLE_NAME}, "
                f"got {table_id!r}"
            )
        capture_origin = event.get("captureOrigin")
        if capture_origin != "LOG":
            raise ValueError(
                f"Event {idx} captureOrigin mismatch: expected 'LOG', got {capture_origin!r}"
            )
        actual_op = event.get("operationType")
        if actual_op != expected_op:
            raise ValueError(
                f"Event {idx} operationType mismatch: expected {expected_op!r}, got {actual_op!r}"
            )
        pk = event.get("primaryKey")
        if not isinstance(pk, dict) or not _is_int_value(pk.get("id"), 2):
            raise ValueError(f"Event {idx} primaryKey mismatch: expected {{'id': 2}}, got {pk!r}")

    insert_ev, update_ev, delete_ev = events

    if insert_ev.get("beforeRow") is not None:
        raise ValueError(
            f"INSERT event beforeRow must be null, got {insert_ev.get('beforeRow')!r}"
        )
    _require_row_fields(
        insert_ev.get("afterRow"),
        label="INSERT.afterRow",
        expected_id=2,
        expected_customer="alice-demo",
        expected_status="NEW",
    )

    _require_row_fields(
        update_ev.get("beforeRow"),
        label="UPDATE.beforeRow",
        expected_id=2,
        expected_customer="alice-demo",
        expected_status="NEW",
    )
    _require_row_fields(
        update_ev.get("afterRow"),
        label="UPDATE.afterRow",
        expected_id=2,
        expected_customer="alice-demo",
        expected_status="SHIPPED",
    )

    _require_row_fields(
        delete_ev.get("beforeRow"),
        label="DELETE.beforeRow",
        expected_id=2,
        expected_customer="alice-demo",
        expected_status="SHIPPED",
    )
    if delete_ev.get("afterRow") is not None:
        raise ValueError(
            f"DELETE event afterRow must be null, got {delete_ev.get('afterRow')!r}"
        )

    return events


def main() -> None:
    demo_dir = lib.prepare_demo_dir(DEMO_NAME)
    log_file = demo_dir / "runtime.log"
    event_file = demo_dir / "events.ndjson"
    state_path = demo_dir / "state"
    control_plane_port = lib.choose_control_plane_port(18085)
    control_plane_url = lib.control_plane_url(control_plane_port)
    source_id = SOURCE_ID
    source_table = SOURCE_TABLE

    # Example deployment shape for this demo:
    # - boot mode: runtime
    # - source: MySQL app.sample_orders
    # - sink: NDJSON file
    dblog_args = [
        "--dblog.boot-mode=runtime",
        f"--dblog.runtime.state-path={state_path}",
        f"--dblog.sink.ndjson.path={event_file}",
        "--dblog.control-plane.enabled=true",
        f"--dblog.control-plane.port={control_plane_port}",
        "--dblog.source.adapter=mysql",
        f"--dblog.source.id={source_id}",
        f"--dblog.source.tables[0]={source_table}",
        "--dblog.source.mysql.jdbc-url=jdbc:mysql://127.0.0.1:3306/app",
        "--dblog.source.mysql.username=dblog",
        "--dblog.source.mysql.password=dblog",
        "--dblog.source.mysql.hostname=127.0.0.1",
        "--dblog.source.mysql.port=3306",
        "--dblog.source.mysql.server-id=223401",
        "--dblog.source.mysql.retry-log-connection-loss=true",
        "--dblog.source.mysql.reconnect-backoff=PT2S",
    ]

    lib.print_demo_header("MySQL -> NDJSON")
    with lib.demo_databases("mysql"):
        lib.wait_for_demo_databases("mysql")
        lib.reset_mysql_sample_orders()

        # Seed one row before startup so the demo shows that runtime mode begins
        # streaming from the current source position instead of auto-dumping history.
        lib.mysql_exec(
            "USE app; INSERT INTO sample_orders (id, customer_name, status) "
            "VALUES (1, 'seed-ndjson', 'PENDING');"
        )

        with lib.background_runtime(log_file, dblog_args) as runtime_proc:
            lib.wait_for_http_endpoint(
                f"{control_plane_url}/api/v1/runtime",
                timeout=120,
                runtime_proc=runtime_proc,
                log_path=log_file,
            )
            print(f"Control plane reachable at {control_plane_url}.")

            # Drive three live mutations after the runtime is already up so the
            # file shows the neutral DBLog event model directly.
            lib.mysql_exec("USE app; DELETE FROM sample_orders WHERE id=2;")
            lib.mysql_exec(
                "USE app; INSERT INTO sample_orders (id, customer_name, status) "
                "VALUES (2, 'alice-demo', 'NEW');"
            )
            lib.mysql_exec(
                "USE app; UPDATE sample_orders SET status='SHIPPED' WHERE id=2;"
            )
            lib.mysql_exec("USE app; DELETE FROM sample_orders WHERE id=2;")

            lib.wait_for_file_lines(event_file, expected_count=3)
            verify_ndjson_events(event_file)

            recent_events = "\n".join(event_file.read_text(encoding="utf-8").splitlines()[-5:])

            print("Demo succeeded.")
            lib.print_structured_summary(
                demo_name=DEMO_NAME,
                runtime_log=log_file,
                control_plane_url_=control_plane_url,
                artifact_name="event_file",
                artifact_path=event_file,
                section_name="recent_events",
                section_content=recent_events,
            )


if __name__ == "__main__":
    main()
