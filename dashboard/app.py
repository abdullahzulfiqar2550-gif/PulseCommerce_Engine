from contextlib import closing

import pandas as pd
import psycopg2
import streamlit as st
from redis.exceptions import RedisError

from pulsecommerce.config import (
    CONSUMER_GROUP,
    DLQ_STREAM_NAME,
    PROJECT_ROOT,
    STREAM_NAME,
    database_connection,
)
from pulsecommerce.streams import redis_client

st.set_page_config(page_title="PulseCommerce dashboard", layout="wide")
st.title("PulseCommerce Engine")
st.caption("Live view of the Redis Streams order-processing pipeline")


def _frame(cursor, query, columns):
    cursor.execute(query)
    return pd.DataFrame(cursor.fetchall(), columns=columns)


def load_dashboard_data():
    client = redis_client()
    stream_entries = client.xlen(STREAM_NAME)
    groups = client.xinfo_groups(STREAM_NAME) if stream_entries else []
    group = next(
        (item for item in groups if item.get("name") == CONSUMER_GROUP),
        None,
    )
    if group is None:
        waiting_entries = stream_entries
        pending_entries = 0
    else:
        waiting_entries = group.get("lag")
        pending_entries = int(
            client.xpending(STREAM_NAME, CONSUMER_GROUP)["pending"]
        )

    dead_letter_entries = client.xlen(DLQ_STREAM_NAME)
    dead_letter_rows = [
        {
            "Stream ID": entry_id,
            "Batch ID": fields.get("batch_id", ""),
            "Source": fields.get("source", ""),
            "Attempts": fields.get("attempts", ""),
            "Error type": fields.get("error_class", ""),
            "Worker": fields.get("worker_id", ""),
        }
        for entry_id, fields in client.xrevrange(DLQ_STREAM_NAME, count=10)
    ]

    with closing(database_connection()) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*), COALESCE(SUM(grand_total), 0) FROM orders"
            )
            total_orders, total_revenue = cursor.fetchone()
            cursor.execute(
                """
                SELECT AVG(processing_time_ms)
                FROM pipeline_metrics
                """
            )
            average_processing_ms = cursor.fetchone()[0]

            source_data = _frame(
                cursor,
                """
                SELECT source, COUNT(*) AS orders
                FROM orders
                GROUP BY source
                ORDER BY orders DESC, source
                """,
                ["Source", "Orders"],
            )
            status_data = _frame(
                cursor,
                """
                SELECT status, COUNT(*) AS batches
                FROM batches
                GROUP BY status
                ORDER BY status
                """,
                ["Status", "Batches"],
            )
            product_data = _frame(
                cursor,
                """
                SELECT product_name, SUM(quantity) AS units,
                       SUM(line_total) AS sales
                FROM order_items
                GROUP BY product_name
                ORDER BY units DESC, product_name
                LIMIT 10
                """,
                ["Product", "Units", "Sales"],
            )
            recent_orders = _frame(
                cursor,
                """
                SELECT o.source_order_id, o.source, o.customer_ref,
                       o.order_time_utc, o.currency, o.grand_total, o.status,
                       COALESCE(b.worker_id, '') AS worker,
                       COALESCE(SUM(i.quantity), 0)::bigint AS items
                FROM orders AS o
                LEFT JOIN batches AS b ON b.batch_id = o.batch_id
                LEFT JOIN order_items AS i ON i.order_id = o.id
                GROUP BY o.id, b.worker_id
                ORDER BY o.ingested_at DESC
                LIMIT 10
                """,
                [
                    "Order ID",
                    "Source",
                    "Customer ref",
                    "Order time",
                    "Currency",
                    "Total",
                    "Status",
                    "Worker",
                    "Items",
                ],
            )
            recent_batches = _frame(
                cursor,
                """
                SELECT batch_id::text, source, status,
                       COALESCE(row_count_hint, 0) AS rows,
                       attempt_count, COALESCE(worker_id, '') AS worker,
                       created_at, completed_at
                FROM batches
                ORDER BY created_at DESC
                LIMIT 10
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
                ],
            )
            worker_data = _frame(
                cursor,
                """
                SELECT worker_id, COUNT(*) AS batch_attempts,
                       SUM(rows_processed) AS orders_processed,
                       ROUND(AVG(processing_time_ms)::numeric, 2) AS avg_ms
                FROM pipeline_metrics
                GROUP BY worker_id
                ORDER BY orders_processed DESC, worker_id
                """,
                ["Worker", "Batch attempts", "Orders processed", "Avg ms"],
            )

    return {
        "waiting_entries": waiting_entries,
        "pending_entries": pending_entries,
        "dead_letter_entries": dead_letter_entries,
        "dead_letter_rows": pd.DataFrame(dead_letter_rows),
        "total_orders": total_orders,
        "total_revenue": total_revenue,
        "average_processing_ms": average_processing_ms,
        "source_data": source_data,
        "status_data": status_data,
        "product_data": product_data,
        "recent_orders": recent_orders,
        "recent_batches": recent_batches,
        "worker_data": worker_data,
    }


@st.fragment(run_every="5s")
def render_live_dashboard():
    try:
        data = load_dashboard_data()
    except (psycopg2.Error, RedisError, OSError) as error:
        st.error(f"Could not load live pipeline data: {error}")
        st.info(
            "Start the Docker services with `docker compose up -d`, "
            "then initialize the schema with `python -m pulsecommerce.init_db`."
        )
        return

    st.caption("Refreshes automatically every 5 seconds.")
    with st.container(horizontal=True):
        st.metric("Orders", f"{data['total_orders']:,}", border=True)
        st.metric(
            "Revenue total",
            f"{float(data['total_revenue']):,.2f}",
            border=True,
        )
        waiting = data["waiting_entries"]
        st.metric(
            "Waiting in stream",
            "Unknown" if waiting is None else f"{waiting:,}",
            border=True,
        )
        st.metric("Pending", f"{data['pending_entries']:,}", border=True)
        st.metric("Dead-letter entries", f"{data['dead_letter_entries']:,}", border=True)
        average = data["average_processing_ms"]
        st.metric(
            "Average processing",
            "n/a" if average is None else f"{float(average):,.1f} ms",
            border=True,
        )

    charts_left, charts_right = st.columns(2)
    with charts_left:
        with st.container(border=True):
            st.subheader("Orders by source")
            if data["source_data"].empty:
                st.info("No orders have been processed yet.")
            else:
                st.bar_chart(data["source_data"], x="Source", y="Orders")

    with charts_right:
        with st.container(border=True):
            st.subheader("Batch status")
            if data["status_data"].empty:
                st.info("No batches have been queued yet.")
            else:
                st.bar_chart(data["status_data"], x="Status", y="Batches")

    with st.container(border=True):
        st.subheader("Top products")
        if data["product_data"].empty:
            st.info("Product data will appear after a batch is processed.")
        else:
            st.dataframe(data["product_data"], hide_index=True)

    with st.container(border=True):
        st.subheader("Recent orders")
        if data["recent_orders"].empty:
            st.info("No orders have been processed yet.")
        else:
            st.dataframe(data["recent_orders"], hide_index=True)

    with st.container(border=True):
        st.subheader("Recent batches")
        if data["recent_batches"].empty:
            st.info("No batches have been queued yet.")
        else:
            st.dataframe(data["recent_batches"], hide_index=True)

    with st.container(border=True):
        st.subheader("Worker performance")
        if data["worker_data"].empty:
            st.info("Worker metrics will appear after processing starts.")
        else:
            st.dataframe(data["worker_data"], hide_index=True)

    with st.container(border=True):
        st.subheader("Recent dead-letter entries")
        if data["dead_letter_rows"].empty:
            st.info("No messages are in the dead-letter stream.")
        else:
            st.dataframe(data["dead_letter_rows"], hide_index=True)


with st.sidebar:
    st.subheader("Run the pipeline")
    st.caption("Run commands from the repository root in separate terminals.")
    st.code(
        '$env:PYTHONPATH = "$PWD\\src"\n'
        "python -m pulsecommerce.worker --worker-id worker-1",
        language="powershell",
    )
    st.code(
        "python -m pulsecommerce.ingest --dummyjson",
        language="powershell",
    )
    st.code(
        "python -m pulsecommerce.ingest --csv "
        "data\\inbox\\Ecommerce_2000.csv",
        language="powershell",
    )

render_live_dashboard()

csv_directory = PROJECT_ROOT / "data"
csv_preview = st.expander("Explore local CSV files", on_change="rerun")
if csv_preview.open:
    with csv_preview:
        csv_files = sorted(csv_directory.glob("*.csv"))
        if not csv_files:
            st.info("No CSV files found in the data folder.")
        else:
            selected_file = st.selectbox(
                "Select a CSV file",
                csv_files,
                format_func=lambda path: path.name,
            )
            preview = pd.read_csv(selected_file, nrows=50)
            st.caption("Previewing up to 50 rows; this does not ingest the file.")
            st.dataframe(preview, hide_index=True)
