"""Run a local synthetic workload against the queue or directly against PostgreSQL."""

import argparse
import json
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from uuid import uuid4

from pulsecommerce.step_06_database import persist_batch, register_batch
from pulsecommerce.config import database_connection
from pulsecommerce.step_02_ingest import _stage_and_enqueue
from pulsecommerce.normalize import normalize_dummyjson
from pulsecommerce.step_03_staging import stage_payload


def synthetic_payload(first_id: int, size: int) -> bytes:
    return json.dumps({"carts": [
        {"id": first_id + index, "userId": 1, "total": 10, "discountedTotal": 10,
         "products": [{"id": 1, "title": "Synthetic product", "price": 10,
                       "quantity": 1, "total": 10, "discountedTotal": 10}]}
        for index in range(size)
    ]}).encode()


def snapshot(run_ref: str) -> tuple[int, int, int, list[float]]:
    with database_connection() as conn, conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT COUNT(*) FILTER (WHERE b.status = 'done'),
                   COUNT(*) FILTER (WHERE b.status = 'dead_letter'),
                   COALESCE(SUM(m.rows_processed), 0),
                   ARRAY[
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY m.commit_observed_ms),
                       percentile_cont(0.95) WITHIN GROUP (ORDER BY m.commit_observed_ms),
                       percentile_cont(0.99) WITHIN GROUP (ORDER BY m.commit_observed_ms)
                   ]
            FROM batches b LEFT JOIN pipeline_metrics m ON b.batch_id = m.batch_id
            WHERE b.source_ref = %s
            """,
            (run_ref,),
        )
        return cursor.fetchone()


def _accept_batch(mode: str, run_ref: str, payload: bytes, size: int) -> int:
    if mode == "queue":
        _stage_and_enqueue("synthetic", run_ref, payload, ".json", size)
    else:
        started_at = time.perf_counter()
        batch_id, checksum = stage_payload(payload)
        register_batch(batch_id, "synthetic", batch_id + ".json", checksum, size, run_ref)
        orders = normalize_dummyjson(payload, source="synthetic")
        persist_batch(batch_id, checksum, "direct", orders, started_at)
    return size


def run(
    mode: str, rate: int, duration: int, batch_size: int, drain_timeout: int, producers: int = 1,
) -> dict:
    first_id = uuid4().int % 10**15
    run_ref = "benchmark:" + str(uuid4())
    offered = accepted = batches = 0
    started = time.monotonic()
    duration_end = started + duration

    with ThreadPoolExecutor(max_workers=producers) as pool:
        pending = set()
        while time.monotonic() < duration_end and offered < rate * duration:
            if len(pending) == producers:
                remaining = max(0, duration_end - time.monotonic())
                completed, pending = wait(pending, timeout=remaining, return_when=FIRST_COMPLETED)
                if not completed:
                    break
                accepted += sum(result.result() for result in completed)
                batches += len(completed)

            target = started + offered / rate
            time.sleep(max(0, target - time.monotonic()))
            if time.monotonic() >= duration_end:
                break
            size = min(batch_size, rate * duration - offered)
            payload = synthetic_payload(first_id + offered, size)
            pending.add(pool.submit(_accept_batch, mode, run_ref, payload, size))
            offered += size

        offer_finished = max(duration_end, time.monotonic())
        accepted += sum(result.result() for result in pending)
        batches += len(pending)

    time.sleep(max(0, offer_finished - time.monotonic()))
    accepts_finished = time.monotonic()
    deadline = accepts_finished + drain_timeout
    done, dead, committed, percentiles = snapshot(run_ref)
    while done + dead < batches and time.monotonic() < deadline:
        time.sleep(0.25)
        done, dead, committed, percentiles = snapshot(run_ref)
    finished = time.monotonic()
    return {
        "run": run_ref, "mode": mode, "target_orders_per_second": rate, "producers": producers,
        "orders_offered": offered, "orders_accepted": accepted, "orders_committed": committed,
        "offered_orders_per_second": offered / max(offer_finished - started, 0.001),
        "accepted_orders_per_second": accepted / max(accepts_finished - started, 0.001),
        "committed_orders_per_second": committed / max(finished - started, 0.001),
        "batches_outstanding": batches - done - dead, "batches_dead_lettered": dead,
        "drain_observation_seconds": finished - accepts_finished,
        "processing_ms": dict(zip(("p50", "p95", "p99"), percentiles)),
    }


def queue_demo(scenario: str) -> None:
    run_id = uuid4()
    if scenario == "poison":
        _stage_and_enqueue("synthetic", f"demo:poison:{run_id}", b"{", ".json", None)
        return

    first_id = run_id.int % 10**15
    for index in range(8):
        payload = synthetic_payload(first_id + index * 100, 100)
        _stage_and_enqueue("synthetic", f"demo:burst:{run_id}", payload, ".json", 100)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("direct", "queue"), default="queue")
    parser.add_argument("--rate", type=int, default=500)
    parser.add_argument("--duration", type=int, default=10)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--drain-timeout", type=int, default=60)
    parser.add_argument("--producers", type=int, default=1, help="Maximum concurrent submissions")
    parser.add_argument("--demo", choices=("burst", "poison"))
    args = parser.parse_args()
    if min(args.rate, args.duration, args.batch_size, args.drain_timeout, args.producers) < 1:
        parser.error("Rates, durations, batch sizes and producer counts must be positive")
    if args.demo:
        queue_demo(args.demo)
    else:
        print(json.dumps(run(args.mode, args.rate, args.duration, args.batch_size, args.drain_timeout, args.producers), indent=2))
