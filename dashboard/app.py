from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Literal
import uuid

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st
from redis.exceptions import RedisError

# Streamlit adds dashboard/ to the import path. The package lives in its sibling src/.
SOURCE_DIR = str(Path(__file__).resolve().parents[1] / "src")
if SOURCE_DIR not in sys.path:
    sys.path.insert(0, SOURCE_DIR)

from pulsecommerce.config import (
    CLAIM_IDLE_MS,
    WC_STORE_URL,
    CONSUMER_GROUP,
    DB_HOST,
    DB_PORT,
    DLQ_STREAM_NAME,
    MAX_DELIVERIES,
    PROJECT_ROOT,
    REDIS_HOST,
    REDIS_PORT,
    STREAM_NAME,
    WORKER_HEARTBEAT_PREFIX,
    WORKER_STOP_PREFIX,
    database_connection,
    staging_path,
)
from pulsecommerce.metrics import sustained_backlog
from pulsecommerce.step_04_streams import queue_counts, redis_client

st.set_page_config(
    page_title="PulseCommerce | Pipeline health",
    page_icon=":material/monitoring:",
    layout="wide",
    initial_sidebar_state="collapsed",
)

QUEUE_ALERT_THRESHOLD = 20
QUEUE_ALERT_WINDOW = timedelta(minutes=2)
QUEUE_HISTORY_WINDOW = timedelta(minutes=30)
QUEUE_HISTORY_LIMIT = 360
REFRESH_INTERVAL_SECONDS = 5
WORKER_LOG_DIRECTORY = PROJECT_ROOT / "data" / "logs"
SALES_STATUSES = {"woocommerce": ["processing", "completed"], "olist": ["delivered"]}
AlertStatus = tuple[str, Literal["red", "orange", "green", "gray"], str]


def _frame(cursor, query: str, columns: list[str], parameters=None) -> pd.DataFrame:
    cursor.execute(query, parameters)
    return pd.DataFrame(cursor.fetchall(), columns=columns)


def _python_environment() -> dict[str, str]:
    environment = os.environ.copy()
    current_pythonpath = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = (
        SOURCE_DIR
        if not current_pythonpath
        else SOURCE_DIR + os.pathsep + current_pythonpath
    )
    return environment


def _output_text(stdout: str | bytes | None, stderr: str | bytes | None) -> str:
    parts = []
    for output in (stdout, stderr):
        if isinstance(output, bytes):
            output = output.decode(errors="replace")
        if output:
            parts.append(output.strip())
    return "\n".join(parts)


def _run_command(
    label: str,
    command: list[str],
    timeout_seconds: int = 120,
) -> bool:
    status = st.status(f"{label} running...", state="running", expanded=True)
    try:
        result = subprocess.run(
            command,
            cwd=PROJECT_ROOT,
            env=_python_environment(),
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        status.write(str(error))
        status.update(label=f"{label} failed", state="error")
        return False

    output = _output_text(result.stdout, result.stderr)
    if output:
        status.code(output[-6000:])
    if result.returncode:
        status.update(
            label=f"{label} failed (exit code {result.returncode})",
            state="error",
        )
        return False

    status.update(label=f"{label} completed", state="complete")
    return True


def _active_worker_ids() -> list[str]:
    client = redis_client()
    return sorted(
        key.removeprefix(WORKER_HEARTBEAT_PREFIX)
        for key in client.scan_iter(
            match=WORKER_HEARTBEAT_PREFIX + "*",
            count=100,
        )
    )


def _launch_worker() -> tuple[str, Path]:
    worker_id = "ui-worker-" + uuid.uuid4().hex[:8]
    WORKER_LOG_DIRECTORY.mkdir(parents=True, exist_ok=True)
    log_path = WORKER_LOG_DIRECTORY / f"{worker_id}.log"
    creation_flags = (
        getattr(subprocess, "DETACHED_PROCESS", 0)
        | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    )
    with log_path.open("a", encoding="utf-8") as log_file:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "pulsecommerce.step_05_worker",
                "--worker-id",
                worker_id,
            ],
            cwd=PROJECT_ROOT,
            env=_python_environment(),
            stdin=subprocess.DEVNULL,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            creationflags=creation_flags,
        )

    time.sleep(1)
    if process.poll() is not None:
        log_output = log_path.read_text(encoding="utf-8", errors="replace")
        raise RuntimeError(
            f"Worker exited with code {process.returncode}. "
            f"Log: {log_path}\n{log_output[-4000:]}"
        )
    return worker_id, log_path


def _request_worker_stops(worker_ids: list[str]) -> list[str]:
    client = redis_client()
    for worker_id in worker_ids:
        client.set(WORKER_STOP_PREFIX + worker_id, "1", ex=30)

    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        remaining = [
            worker_id
            for worker_id in worker_ids
            if client.exists(WORKER_HEARTBEAT_PREFIX + worker_id)
        ]
        if not remaining:
            return []
        time.sleep(0.25)
    return remaining


def _rerun_after_worker_action(message: str) -> None:
    st.session_state["pipeline_control_notice"] = message
    load_monitor_data.clear()
    st.rerun()


@st.cache_data(ttl=3, max_entries=1, show_spinner=False)
def load_monitor_data() -> dict[str, Any]:
    client = redis_client()
    waiting_entries, pending_entries = queue_counts(client)

    queue_depth = (
        None
        if waiting_entries is None
        else int(waiting_entries) + pending_entries
    )
    active_workers = sorted(
        key.removeprefix(WORKER_HEARTBEAT_PREFIX)
        for key in client.scan_iter(
            match=WORKER_HEARTBEAT_PREFIX + "*",
            count=100,
        )
    )
    timestamps = client.mget([WORKER_HEARTBEAT_PREFIX + worker for worker in active_workers]) if active_workers else []
    heartbeats = [(worker, max(0, int(time.time() - float(ts))))
                  for worker, ts in zip(active_workers, timestamps) if ts is not None]
    dead_letter_rows = [
        {
            "Stream ID": entry_id,
            "Batch ID": fields.get("batch_id", ""),
            "Source": fields.get("source", ""),
            "Attempts": fields.get("attempts", ""),
            "Error type": fields.get("error_class", ""),
            "Error": fields.get("error_message", ""),
            "Worker": fields.get("worker_id", ""),
        }
        for entry_id, fields in client.xrevrange(DLQ_STREAM_NAME, count=25) or []
        if entry_id and fields
    ]

    with closing(database_connection()) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM pipeline_metrics
                WHERE recorded_at >= NOW() - INTERVAL '1 minute'
                """
            )
            batches_per_minute = int(cursor.fetchone()[0])

            worker_rate_data = _frame(
                cursor,
                """
                SELECT date_trunc('minute', recorded_at) AS minute,
                       worker_id, COUNT(*) AS batches
                FROM pipeline_metrics
                WHERE recorded_at >= NOW() - INTERVAL '30 minutes'
                GROUP BY minute, worker_id
                ORDER BY minute, worker_id
                """,
                ["Minute", "Worker", "Batches"],
            )
            worker_p95_data = _frame(
                cursor,
                """
                SELECT worker_id,
                       percentile_cont(0.95)
                           WITHIN GROUP (ORDER BY commit_observed_ms) / 1000.0
                           AS p95_seconds
                FROM pipeline_metrics
                WHERE recorded_at >= NOW() - INTERVAL '30 minutes'
                GROUP BY worker_id
                ORDER BY worker_id
                """,
                ["Worker", "P95 seconds"],
            )
            currency_data = _frame(
                cursor,
                """
                SELECT currency, COUNT(*) AS orders,
                       SUM(grand_total) AS order_value
                FROM orders
                WHERE source = 'woocommerce' AND status = ANY(%s)
                GROUP BY currency
                ORDER BY currency
                """,
                ["Currency", "Orders", "Order value"],
                (SALES_STATUSES["woocommerce"],),
            )
            recent_batches = _frame(
                cursor,
                """
                SELECT batch_id::text, source, status,
                       COALESCE(row_count_hint, 0) AS rows,
                       attempt_count, COALESCE(worker_id, '') AS worker,
                       created_at, completed_at, COALESCE(last_error, '') AS error
                FROM batches
                ORDER BY created_at DESC
                LIMIT 25
                """,
                [
                    "Batch ID",
                    "Source",
                    "Status",
                    "Rows",
                    "Attempts",
                    "Worker",
                    "Created",
                    "Completed",
                    "Error",
                ],
            )
            recent_orders = _frame(
                cursor,
                """
                SELECT o.source_order_id, o.source, o.currency,
                       o.grand_total, o.status, o.order_time_utc,
                       COALESCE(b.worker_id, '') AS worker
                FROM orders AS o
                LEFT JOIN batches AS b ON b.batch_id = o.batch_id
                ORDER BY o.ingested_at DESC
                LIMIT 25
                """,
                [
                    "Order ID",
                    "Source",
                    "Currency",
                    "Total",
                    "Status",
                    "Order time",
                    "Worker",
                ],
            )

            staged_paths: dict[str, str] = {}
            if dead_letter_rows:
                batch_ids = [row["Batch ID"] for row in dead_letter_rows]
                cursor.execute(
                    """
                    SELECT batch_id::text, staged_path
                    FROM batches
                    WHERE batch_id::text = ANY(%s)
                    """,
                    (batch_ids,),
                )
                staged_paths = dict(cursor.fetchall())

    missing_payloads = 0
    for row in dead_letter_rows:
        relative_path = staged_paths.get(row["Batch ID"])
        payload_available = bool(
            relative_path and staging_path(relative_path).is_file()
        )
        row["Payload file"] = "Available" if payload_available else "Missing"
        if not payload_available:
            missing_payloads += 1

    return {
        "queue_depth": queue_depth,
        "waiting_entries": waiting_entries,
        "pending_entries": pending_entries,
        "active_workers": [worker for worker, _ in heartbeats],
        "heartbeats": heartbeats,
        "batches_per_minute": batches_per_minute,
        "worker_rate_data": worker_rate_data,
        "worker_p95_data": worker_p95_data,
        "dead_letter_count": client.xlen(DLQ_STREAM_NAME),
        "dead_letter_rows": pd.DataFrame(dead_letter_rows),
        "missing_payloads": missing_payloads,
        "currency_data": currency_data,
        "recent_batches": recent_batches,
        "recent_orders": recent_orders,
    }


def _load_or_report() -> dict[str, Any] | None:
    try:
        return load_monitor_data()
    except (psycopg2.Error, RedisError, OSError, ValueError) as error:
        st.error(f"Could not load pipeline health data: {error}")
        st.info(
            "Start Redis and PostgreSQL with `docker compose up -d`, "
            "then initialize the database with "
            "`python -m pulsecommerce.init_db`."
        )
        return None


def _queue_history(queue_depth: int | None) -> list[dict[str, Any]]:
    now = datetime.now(timezone.utc)
    history = list(st.session_state.get("queue_history", []))
    if queue_depth is not None:
        history.append({"time": now, "depth": queue_depth})
    cutoff = now - QUEUE_HISTORY_WINDOW
    history = [
        point for point in history
        if point["time"] >= cutoff
    ][-QUEUE_HISTORY_LIMIT:]
    st.session_state["queue_history"] = history
    return history


def _backlog_status(
    history: list[dict[str, Any]],
    queue_depth: int | None,
) -> AlertStatus:
    if queue_depth is None:
        return "Unknown", "gray", "Redis has not reported consumer-group lag."
    if queue_depth <= QUEUE_ALERT_THRESHOLD:
        return "Normal", "green", "Queue depth is at or below the alert threshold."
    if sustained_backlog(
        history, datetime.now(timezone.utc), QUEUE_ALERT_THRESHOLD, QUEUE_ALERT_WINDOW,
        max_gap=timedelta(seconds=3 * REFRESH_INTERVAL_SECONDS),
    ):
        return "Alert", "red", "Queue depth has stayed above 20 for 2 minutes."
    return "Watching", "orange", "Queue depth is above 20. Checking duration."


def _dead_letter_status(
    dead_letter_count: int,
) -> AlertStatus:
    previous_count = st.session_state.get("previous_dead_letter_count")
    st.session_state["previous_dead_letter_count"] = dead_letter_count
    if dead_letter_count == 0:
        return "Clear", "green", "No dead-letter entries."
    if previous_count is not None and dead_letter_count > previous_count:
        return (
            "Alert",
            "red",
            f"DLQ count increased from {previous_count} to {dead_letter_count}.",
        )
    return (
        "Review",
        "orange",
        f"{dead_letter_count} existing dead-letter entry/entries need attention.",
    )


def _render_queue_chart(history: list[dict[str, Any]]) -> None:
    with st.container(border=True):
        st.markdown("**Queue depth · alert above 20**")
        st.caption("History is sampled while this dashboard session is open.")
        if len(history) < 2:
            st.caption("Collecting queue samples; this chart fills as the monitor runs.")
            return

        chart_data = pd.DataFrame(
            [
                {
                    "Time": point["time"],
                    "Queue depth": point["depth"],
                    "Alert threshold": QUEUE_ALERT_THRESHOLD,
                }
                for point in history
            ]
        )
        depth_line = alt.Chart(
            chart_data, mark=alt.MarkDef(type="line", color="#4d8dff", strokeWidth=2),
        ).encode(
            x=alt.X("Time:T", title=None, axis=alt.Axis(format="%H:%M:%S")),
            y=alt.Y("Queue depth:Q", title=None, scale=alt.Scale(zero=True)),
            tooltip=[
                alt.Tooltip("Time:T", format="%H:%M:%S"),
                alt.Tooltip("Queue depth:Q"),
            ],
        )
        threshold_line = alt.Chart(
            chart_data, mark=alt.MarkDef(type="line", color="#e44b58", strokeDash=[5, 4], strokeWidth=1),
        ).encode(
            x=alt.X("Time:T", title=None),
            y=alt.Y("Alert threshold:Q", title=None),
            tooltip=[alt.Tooltip("Alert threshold:Q")],
        )
        st.altair_chart((depth_line + threshold_line).properties(height=145))


def _render_alerts(
    worker_count: int,
    queue_status: AlertStatus,
    dead_letter_count: int,
    missing_payloads: int,
) -> None:
    with st.container(border=True):
        st.markdown("**Alert rules**")
        rows: list[tuple[str, AlertStatus]] = [
            (
                "WorkerDown",
                ("Normal", "green", f"{worker_count} worker(s) reporting heartbeat.")
                if worker_count
                else ("Alert", "red", "No live worker heartbeat detected."),
            ),
            ("QueueBacklog (depth > 20 for 2m)", queue_status),
            ("DeadLetterGrowing", _dead_letter_status(dead_letter_count)),
            (
                "ReplayPayloadMissing",
                ("Ready", "green", "Dead-letter payloads are available.")
                if not missing_payloads
                else (
                    "Blocked",
                    "red",
                    f"{missing_payloads} payload file(s) are missing.",
                ),
            ),
        ]
        for title, (status, color, detail) in rows:
            with st.container(border=True):
                with st.container(
                    horizontal=True,
                    vertical_alignment="center",
                ):
                    st.markdown(f"**{title}**")
                    st.badge(status, color=color)
                st.caption(detail)
        st.caption("Dashboard checks only; no external alert notifications are configured.")


def render_pipeline_study(data: dict[str, Any] | None) -> None:
    st.header("Follow a batch")
    st.caption("Choose a recent batch to connect each pipeline step with its recorded state.")

    columns = st.columns(3, gap="small")
    stages = (
        ("Pull orders", "A scheduled HTTPS request or a local CSV supplies a batch.",
         "step_01_scheduler.py  /  step_02_ingest.py"),
        ("Stage and queue", "Save the input with a checksum. Publish its reference with XADD.",
         "step_03_staging.py  /  step_04_streams.py"),
        ("Process and commit", "A worker pulls the entry and acknowledges it after PostgreSQL commits.",
         "step_05_worker.py  /  step_06_database.py"),
    )
    for column, (title, explanation, files) in zip(columns, stages):
        with column.container(border=True):
            st.markdown(f"**{title}**")
            st.write(explanation)
            st.caption(files)

    if data is not None:
        batches = data["recent_batches"]
        if batches.empty:
            st.info("No batch records yet. Queue a synthetic burst under Pipeline controls to follow one here.")
        else:
            options = batches.set_index("Batch ID")
            selected = st.selectbox(
                "Batch", options=options.index.tolist(), key="study_batch",
                format_func=lambda batch_id: f"{options.at[batch_id, 'Source']} / {batch_id[:8]}",
            )
            batch = options.loc[selected]
            status = batch["Status"]
            meaning = {
                "pending": ("Pending publication", "The batch is registered. Queue publication may still be in progress."),
                "queued": ("Queued", "The producer recorded publication to Redis."),
                "processing": ("Processing", "A worker started reading and processing this batch."),
                "done": ("Committed", "PostgreSQL committed this batch. A lost acknowledgement can cause Redis to redeliver it."),
                "failed": ("Retry pending", "Processing failed. A worker can claim the entry again after it becomes idle."),
                "dead_letter": ("Dead letter", "The batch reached the dead-letter queue and can be inspected or replayed."),
            }
            label, detail = meaning.get(status, (str(status), ""))
            st.markdown(f"**{label}**")
            st.write(detail)
            created, attempts, worker = st.columns(3, gap="small")
            created.metric("Registered", pd.Timestamp(batch["Created"]).strftime("%H:%M:%S %Z"))
            attempts.metric("Attempts", int(batch["Attempts"]))
            worker.metric("Last worker", batch["Worker"] or "Unassigned")
            if pd.notna(batch["Completed"]):
                st.caption(f"Database completion recorded at {batch['Completed']}.")
            if batch["Error"]:
                st.warning(str(batch["Error"]))

    with st.expander("How retries and replay work"):
        st.markdown(
            "- **Worker stops:** Redis keeps delivered work pending. Another worker can reclaim it after the lease expires.\n"
            "- **Commit succeeds before acknowledgement:** PostgreSQL records completion. A duplicate delivery can be acknowledged safely.\n"
            "- **Queue entry disappears:** Reconciliation can restore an unfinished batch using its saved file reference.\n"
            "- **Invalid input keeps failing:** The batch moves to the dead-letter stream. Replay creates a new batch."
        )


def _table(headers, rows, empty):
    from html import escape

    head = "".join(f"<th>{escape(label)}</th>" for label in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(str(value))}</td>" for value in row) + "</tr>"
        for row in rows
    )
    if not body:
        body = f'<tr><td colspan="{len(headers)}">{escape(empty)}</td></tr>'
    st.html(f'<div class="pc-table"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>')


STATES = {"All states": None, "Staged": "pending", "Queued": "queued",
          "Processing": "processing", "Completed": "done", "Failed": "failed",
          "Dead letter": "dead_letter"}


def render_batches():
    title, search, state = st.columns([2, 2, 1.4], vertical_alignment="center")
    title.subheader("Batch activity", anchor=False)
    term = search.text_input("Find a batch", placeholder="Source, batch ID or worker", label_visibility="collapsed")
    choice = state.selectbox("Batch status", list(STATES), label_visibility="collapsed")
    filters = (term.strip().lower(), STATES[choice])
    if st.session_state.get("batch_filters") != filters:
        st.session_state.batch_filters = filters
        st.session_state.batch_page = 0
    page = st.session_state.batch_page
    with closing(database_connection()) as conn, conn.cursor() as cursor:
        batches = _frame(cursor, """
            SELECT source, status, row_count_hint, worker_id, attempt_count,
                   created_at AT TIME ZONE 'UTC', batch_id::text, last_error
            FROM batches
            WHERE (%s IS NULL OR status = %s)
              AND strpos(lower(concat_ws(' ',source,worker_id,batch_id)), %s) > 0
            ORDER BY created_at DESC, batch_id DESC LIMIT 11 OFFSET %s
        """, ["Source", "Status", "Rows", "Worker", "Attempts", "Created (UTC)", "Batch ID", "Error"],
            (filters[1], filters[1], filters[0], page * 10))
    if batches.empty:
        st.info("No matching batches on this page." if page or any(filters) else
                "No batches yet. Open Controls to import orders or queue a test batch.")
    else:
        labels = {value: key for key, value in STATES.items()}
        batches["Status"] = batches["Status"].replace(labels)
        st.dataframe(batches.head(10), hide_index=True, width="stretch",
                     column_config={"Created (UTC)": st.column_config.DatetimeColumn(format="DD MMM YYYY, HH:mm:ss")})
    with st.container(horizontal=True, vertical_alignment="center"):
        st.caption(f"Page {page + 1}  ·  Newest first  ·  Up to 10 batches per page")
        def move_page(delta):
            st.session_state.batch_page += delta
        st.button("Previous", disabled=page == 0, on_click=move_page, args=(-1,))
        st.button("Next", disabled=len(batches) <= 10, on_click=move_page, args=(1,))


@st.fragment(run_every=f"{REFRESH_INTERVAL_SECONDS}s")
def render_pipeline_monitor():
    data = _load_or_report()
    if data is None:
        return
    queue_depth = data["queue_depth"]
    history = _queue_history(queue_depth)
    queue_status = _backlog_status(history, queue_depth)
    worker_count = len(data["active_workers"])
    waiting = data["waiting_entries"]
    pending = data["pending_entries"]
    dead = data["dead_letter_count"]
    now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    status = "Workers online" if worker_count else "No workers online"
    tone = "green" if worker_count else "amber"
    st.html(f"""<div class="pc-heading"><h2>Order pipeline</h2>
        <span class="{tone}">● &nbsp;{status}</span><small>Updated {now} &nbsp; / &nbsp; Every 5s</small></div>""")
    cards = [
        ("Queue depth", queue_depth, "Waiting + unacknowledged", "blue"),
        ("Online workers", worker_count, "Active Redis heartbeats", "teal"),
        ("Throughput", data["batches_per_minute"], "Batches committed in 60s", "violet"),
        ("Dead letters", dead, "Retained stream entries", "orange"),
    ]
    tiles = "".join(
        f'<section class="{color}"><span>{name}</span><strong>{value if value is not None else "—"}</strong><small>{note}</small></section>'
        for name, value, note, color in cards
    )
    st.html(f'<div class="pc-cards">{tiles}</div>')
    left, right = st.columns(2, gap="medium")
    with left:
        st.subheader("Queues", anchor=False)
        st.caption(f"Redis Streams  /  {CONSUMER_GROUP}")
        _table(["Stream", "State", "Batches"], [
            (STREAM_NAME, "Waiting", waiting if waiting is not None else "Unknown"),
            (STREAM_NAME, "Pending acknowledgement", pending),
            (DLQ_STREAM_NAME, "Dead letter", dead),
        ], "No queues")
    with right:
        st.subheader("Workers", anchor=False)
        st.caption("Heartbeat age and completed batches over the last 30 minutes")
        counts = data["worker_rate_data"].groupby("Worker")["Batches"].sum().to_dict()
        _table(["Worker ID", "Heartbeat", "Batches"], [
            (worker, f"{age}s ago", counts.get(worker, 0))
            for worker, age in data["heartbeats"]
        ], "No active heartbeats. Start a worker from Controls.")
    if not worker_count and (pending or waiting):
        st.warning("Batches are waiting for a worker. Open Controls to start one.")
    with st.container(border=True):
        try:
            render_batches()
        except psycopg2.Error:
            st.warning("Could not refresh batch activity. Retrying in five seconds.")
    with st.expander("Performance and alerts"):
        render_performance(data, history, queue_status, worker_count)
    with st.expander("Trace a recent batch"):
        render_pipeline_study(data)


def render_performance(data, history, queue_status, worker_count):
    left, right = st.columns([1.5, 1], gap="small")
    with left:
        with st.container(border=True):
            st.markdown("**Batches processed per worker · per minute**")
            rates = data["worker_rate_data"]
            if rates.empty:
                st.caption("No batches were committed in the last 30 minutes.")
            else:
                st.line_chart(
                    rates,
                    x="Minute",
                    y="Batches",
                    color="Worker",
                    height=140,
                )
    with right:
        _render_queue_chart(history)

    left, right = st.columns([1.5, 1], gap="small")
    with left:
        with st.container(border=True):
            st.markdown("**Processing time p95 · seconds**")
            st.caption(
                "Calculated from recorded worker samples for the last 30 minutes."
            )
            p95_data = data["worker_p95_data"]
            if p95_data.empty:
                st.caption("No recent worker timing samples.")
            else:
                st.bar_chart(
                    p95_data,
                    x="P95 seconds",
                    y="Worker",
                    horizontal=True,
                    height=145,
                )
    with right:
        _render_alerts(
            worker_count,
            queue_status,
            data["dead_letter_count"],
            data["missing_payloads"],
        )

    with st.expander("Project and data details", icon=":material/info:"):
        st.markdown(
            "**Data path**  \n"
            "WooCommerce / DummyJSON / Kaggle CSV / Olist CSVs → checksummed local staging → "
            "Redis Streams → Python workers → PostgreSQL → this dashboard"
        )
        st.markdown(
            "**Reliability**  \n"
            "At-least-once delivery, database uniqueness constraints for replay "
            "safety, idle pending-entry recovery, bounded retries, and a Redis "
            "dead-letter stream. This is not exactly-once processing."
        )
        st.markdown(
            f"**Runtime**  \n"
            f"Redis `{REDIS_HOST}:{REDIS_PORT}` · PostgreSQL `{DB_HOST}:{DB_PORT}` · "
            f"pending recovery after {CLAIM_IDLE_MS:,} ms · "
            f"DLQ after {MAX_DELIVERIES} deliveries"
        )
        if not data["currency_data"].empty:
            st.markdown("**WooCommerce order value by currency**")
            st.dataframe(data["currency_data"], hide_index=True)

    with st.expander("Recent batches, orders, and dead-letter details"):
        st.markdown("**Recent batches**")
        st.dataframe(data["recent_batches"], hide_index=True)
        st.markdown("**Recent orders**")
        st.dataframe(data["recent_orders"], hide_index=True)
        st.markdown("**Dead-letter entries**")
        if data["dead_letter_rows"].empty:
            st.caption("No entries are currently in the Redis dead-letter stream.")
        else:
            st.dataframe(data["dead_letter_rows"], hide_index=True)


def render_pipeline_controls() -> None:
    st.subheader("Pipeline controls")
    with st.container(border=True):
        st.caption(
            "Run fixed local pipeline actions. Commands are allow-listed; "
            "worker logs are written to data\\logs."
        )
        notice = st.session_state.pop("pipeline_control_notice", None)
        if notice:
            st.success(notice)

        try:
            active_workers = _active_worker_ids()
        except RedisError as error:
            active_workers = []
            st.warning(f"Could not list workers because Redis is unavailable: {error}")

        if os.getenv("PULSE_COMPOSE_DEMO") != "1":
            start, services, initialize, stop_services = st.columns(4)
            if start.button(
                "Start pipeline",
                type="primary",
                help="Start Redis/PostgreSQL, initialize the schema, and start a worker if none is active.",
                width="stretch",
            ):
                if _run_command(
                    "Start Redis and PostgreSQL",
                    ["docker", "compose", "up", "-d", "--wait"],
                    timeout_seconds=240,
                ) and _run_command(
                    "Initialize database",
                    [sys.executable, "-m", "pulsecommerce.init_db"],
                ):
                    try:
                        active_workers = _active_worker_ids()
                        if active_workers:
                            st.success(
                                "Infrastructure is ready; active worker(s): "
                                + ", ".join(active_workers)
                            )
                        else:
                            worker_id, log_path = _launch_worker()
                            _rerun_after_worker_action(
                                f"Started {worker_id}. Worker log: {log_path}"
                            )
                    except (OSError, RedisError, RuntimeError) as error:
                        st.error(f"Could not start a worker: {error}")

            if services.button("Start services", width="stretch"):
                _run_command(
                    "Start Redis and PostgreSQL",
                    ["docker", "compose", "up", "-d", "--wait"],
                    timeout_seconds=240,
                )
            if stop_services.button("Stop services", width="stretch"):
                _run_command(
                    "Stop Redis and PostgreSQL",
                    ["docker", "compose", "down"],
                    timeout_seconds=120,
                )
            if initialize.button("Initialize database", width="stretch"):
                _run_command(
                    "Initialize database",
                    [sys.executable, "-m", "pulsecommerce.init_db"],
                )

            st.markdown("**Workers**")
            worker_start, worker_select, worker_stop = st.columns([1, 2, 1])
            if worker_start.button("Start worker", width="stretch"):
                try:
                    worker_id, log_path = _launch_worker()
                    _rerun_after_worker_action(
                        f"Started {worker_id}. Worker log: {log_path}"
                    )
                except (OSError, RedisError, RuntimeError) as error:
                    st.error(f"Could not start a worker: {error}")

            worker_ids = active_workers
            selected_worker = worker_select.selectbox(
                "Active worker",
                options=worker_ids or ["No active workers"],
                disabled=not worker_ids,
                label_visibility="collapsed",
            )
            if worker_stop.button(
                "Stop worker",
                disabled=not worker_ids,
                width="stretch",
            ):
                try:
                    remaining = _request_worker_stops([selected_worker])
                    if remaining:
                        st.warning(
                            f"Stop requested; still waiting for: {', '.join(remaining)}"
                        )
                    else:
                        _rerun_after_worker_action(f"Stopped {selected_worker}.")
                except RedisError as error:
                    st.error(f"Could not stop {selected_worker}: {error}")

            if st.button(
                "Stop pipeline",
                help="Gracefully stop active workers, then stop Redis and PostgreSQL.",
            ):
                try:
                    active_workers = _active_worker_ids()
                    remaining = _request_worker_stops(active_workers)
                except RedisError as error:
                    st.error(f"Could not safely stop workers because Redis failed: {error}")
                else:
                    if remaining:
                        st.warning(
                            "Services remain running because these workers did not "
                            f"stop: {', '.join(remaining)}"
                        )
                    else:
                        if _run_command(
                            "Stop Redis and PostgreSQL",
                            ["docker", "compose", "down"],
                            timeout_seconds=120,
                        ):
                            st.session_state["pipeline_control_notice"] = (
                                "Pipeline stopped."
                            )
                            load_monitor_data.clear()
                            st.rerun()

        st.markdown("**Ingest and recovery**")
        kaggle_csv = PROJECT_ROOT / "data" / "inbox" / "Ecommerce_2000.csv"
        olist_files = [
            "olist_orders_dataset.csv",
            "olist_customers_dataset.csv",
            "olist_order_items_dataset.csv",
            "olist_products_dataset.csv",
        ]
        olist_ready = all(
            (PROJECT_ROOT / "data" / filename).is_file()
            for filename in olist_files
        )
        ingest_columns = st.columns(4)
        if ingest_columns[0].button(
            "Download Kaggle CSV",
            width="stretch",
        ):
            _run_command(
                "Download Kaggle CSV",
                [sys.executable, "-m", "pulsecommerce.download_kaggle"],
                timeout_seconds=300,
            )
        if ingest_columns[1].button(
            "Ingest Kaggle CSV",
            disabled=not kaggle_csv.is_file(),
            help="Download the dataset first if the CSV is not present.",
            width="stretch",
        ):
            _run_command(
                "Ingest Kaggle CSV",
                [sys.executable, "-m", "pulsecommerce.step_02_ingest"],
                timeout_seconds=300,
            )
        if ingest_columns[2].button(
            "Ingest DummyJSON",
            width="stretch",
        ):
            _run_command(
                "Ingest DummyJSON",
                [sys.executable, "-m", "pulsecommerce.step_02_ingest", "--dummyjson"],
                timeout_seconds=180,
            )

        if ingest_columns[3].button(
            "Import WooCommerce orders",
            disabled=not WC_STORE_URL,
            help="Configure WC_STORE_URL and a read-only API key in .env.",
            width="stretch",
        ):
            _run_command(
                "Import WooCommerce orders",
                [sys.executable, "-m", "pulsecommerce.step_02_ingest", "--woocommerce"],
                timeout_seconds=300,
            )

        olist, reconcile = st.columns(2)
        if olist.button(
            "Ingest Olist CSVs",
            disabled=not olist_ready,
            help="Requires the four Olist CSV files under data\\.",
            width="stretch",
        ):
            _run_command(
                "Ingest Olist CSVs",
                [sys.executable, "-m", "pulsecommerce.step_02_ingest", "--olist"],
                timeout_seconds=300,
            )
        if reconcile.button("Reconcile pending batches", width="stretch"):
            _run_command(
                "Reconcile pending batches",
                [sys.executable, "-m", "pulsecommerce.step_07_reconcile"],
            )

        st.markdown("**Demo and replay**")
        burst, poison = st.columns(2)
        if burst.button("Queue 8 synthetic batches", width="stretch"):
            _run_command("Queue demo burst", [sys.executable, "-m", "pulsecommerce.step_09_benchmark", "--demo", "burst"])
        if poison.button("Queue malformed batch", width="stretch"):
            _run_command("Queue malformed batch", [sys.executable, "-m", "pulsecommerce.step_09_benchmark", "--demo", "poison"])

        try:
            dead_letters = load_monitor_data()["dead_letter_rows"]
        except (RedisError, psycopg2.Error):
            dead_letters = pd.DataFrame()

        if not dead_letters.empty:
            entries = dead_letters.set_index("Stream ID")
            selected_entry = st.selectbox(
                "Dead-letter entry",
                options=entries.index.tolist(),
                format_func=lambda entry_id: f"{entry_id} / {entries.at[entry_id, 'Batch ID']}",
            )
            payload_missing = entries.at[selected_entry, "Payload file"] != "Available"
            if payload_missing:
                st.warning("The staged file is missing. Restore it or re-import the source to process the data again.")
            if st.button("Replay selected batch", disabled=payload_missing):
                _run_command(
                    "Replay selected batch",
                    [sys.executable, "-m", "pulsecommerce.step_08_replay", selected_entry],
                )


@st.cache_data(ttl=30, max_entries=64, show_spinner=False)
def sales_report(source: str, currency: str, start: date, end: date) -> dict:
    start_utc = datetime.combine(start, datetime.min.time(), tzinfo=timezone.utc)
    end_utc = datetime.combine(end + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc)
    filters = (source, currency, start_utc, end_utc, SALES_STATUSES[source])
    order_filter = """
        o.source = %s AND o.currency = %s
        AND o.order_time_utc >= %s AND o.order_time_utc < %s
        AND o.status = ANY(%s)
    """
    with closing(database_connection()) as connection, connection.cursor() as cursor:
        connection.set_session(isolation_level="REPEATABLE READ", readonly=True)
        cursor.execute(f"""
            SELECT COUNT(*), COALESCE(SUM(o.grand_total), 0)
            FROM orders o WHERE {order_filter}
        """, filters)
        count, value = cursor.fetchone()
        daily = _frame(cursor, f"""
            SELECT (o.order_time_utc AT TIME ZONE 'UTC')::date, SUM(o.grand_total)
            FROM orders o WHERE {order_filter}
            GROUP BY 1 ORDER BY 1
        """, ["Date", "Order value"], filters)
        products = _frame(cursor, f"""
            SELECT i.product_name, i.sku, i.product_ref, SUM(i.quantity),
                   -- Older Olist imports included freight in line_total.
                   SUM(CASE WHEN o.source = 'olist' THEN i.unit_price * i.quantity
                            ELSE i.line_total END) AS item_value
            FROM order_items i JOIN orders o ON o.id = i.order_id
            WHERE {order_filter}
            GROUP BY 1, 2, 3
            ORDER BY item_value DESC, i.product_name, i.sku, i.product_ref
            LIMIT 20
        """, ["Product", "SKU", "Product ID", "Units", "Item value"], filters)
    return {"orders": count, "value": value, "daily": daily, "products": products}


@st.cache_data(ttl=30, max_entries=2, show_spinner=False)
def sales_periods(source: str) -> list:
    with closing(database_connection()) as connection, connection.cursor() as cursor:
        cursor.execute("""
            SELECT currency, MAX((order_time_utc AT TIME ZONE 'UTC')::date)
            FROM orders WHERE source = %s AND status = ANY(%s)
            GROUP BY currency ORDER BY currency
        """, (source, SALES_STATUSES[source]))
        return cursor.fetchall()


def render_sales_workspace() -> None:
    st.title("Sales performance")
    st.caption("Find which products customers buy and how order value changes over time.")
    try:
        woo_periods = sales_periods("woocommerce")
        olist_periods = sales_periods("olist")
    except psycopg2.Error:
        st.error("Orders are temporarily unavailable. Try again when the database is online.")
        return
    source = st.radio(
        "Order source", ["woocommerce", "olist"], horizontal=True,
        index=0 if woo_periods or not olist_periods else 1,
        format_func={"woocommerce": "My WooCommerce orders", "olist": "Olist historical dataset"}.get,
    )
    periods = dict(woo_periods if source == "woocommerce" else olist_periods)
    if not periods:
        if source == "woocommerce":
            st.info("No processing or completed WooCommerce orders are available.")
        else:
            st.info("No delivered Olist orders are available.")
        return

    left, right = st.columns([1, 2])
    currency = left.selectbox("Currency", list(periods))
    end = periods[currency]
    window = right.date_input("Order dates (UTC)", (end - timedelta(days=29), end),
                              key=f"sales_dates_{source}_{currency}")
    if len(window) != 2:
        st.info("Select a start and end date.")
        return
    try:
        data = sales_report(source, currency, *window)
    except psycopg2.Error:
        st.error("The sales report could not be loaded. Try again in a moment.")
        return

    if not data["orders"]:
        st.info("No eligible orders in that period. Try another date range.")
        return

    count, value = data["orders"], data["value"]
    cards = st.columns(3, gap="small")
    cards[0].metric("Orders", f"{count:,}", border=True)
    cards[1].metric("Order value", f"{currency} {value:,.2f}", border=True)
    cards[2].metric("Average order value", f"{currency} {value / count:,.2f}", border=True)
    st.caption(
        "WooCommerce uses the status recorded at import. This view includes processing and completed orders."
        if source == "woocommerce" else "Historical Olist data. This view includes delivered orders."
    )

    trend, top = st.columns([3, 2], gap="medium")
    with trend:
        st.subheader("Daily order value")
        daily = data["daily"].set_index("Date")
        daily.index = pd.to_datetime(daily.index)
        daily = daily.reindex(pd.date_range(*window), fill_value=0)
        st.line_chart(daily.astype(float), height=260)
    with top:
        st.subheader("Products by item value")
        products = data["products"]
        if products.empty:
            st.caption("There are no line items for these orders.")
        else:
            st.dataframe(products, hide_index=True, height=260)
            st.download_button(
                "Download product report", products.to_csv(index=False).encode("utf-8"),
                file_name="pulsecommerce-products.csv", mime="text/csv",
            )
    st.caption("Order value includes shipping. Item value excludes shipping and order-level taxes.")



st.html(Path(__file__).with_name("style.css"))
brand, navigation = st.columns([1.2, 1], vertical_alignment="center")
with brand:
    st.html("""<div class="pc-brand"><svg width="36" height="36" viewBox="0 0 36 36">
        <rect width="36" height="36" rx="10" fill="#2457DB"/>
        <path d="M5 19H12L16 9L21 27L25 17H31" fill="none" stroke="white" stroke-width="2.6" stroke-linejoin="round"/>
        </svg>PulseCommerce <small>ENGINE</small></div>""")
view = navigation.segmented_control("Workspace", ["Operations", "Sales", "Controls"],
    default="Operations", label_visibility="collapsed", width="stretch")
if view == "Sales":
    render_sales_workspace()
elif view == "Controls":
    render_pipeline_controls()
else:
    render_pipeline_monitor()
