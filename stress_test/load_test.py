#!/usr/bin/env python3
"""
Stress test for the Stateful Streaming Mini-System.

Measures:
  - Input / output throughput (events/sec)
  - Success / error / lost counts
  - End-to-end latency: p50, p95, p99, min, avg, max
  - Max concurrent sessions handled
  - Bottleneck analysis

Usage:
  python load_test.py
  SESSIONS=100 EVENTS_PER_SESSION=50 python load_test.py
"""

import json
import os
import statistics
import threading
import time
from datetime import datetime

from confluent_kafka import Consumer, KafkaError, Producer

# ---------------------------------------------------------------------------
# Configuration (overridable via env vars)
# ---------------------------------------------------------------------------
KAFKA_BROKER        = os.getenv("KAFKA_BROKER", "127.0.0.1:19092")
INPUT_TOPIC         = os.getenv("INPUT_TOPIC", "input-topic")
OUTPUT_TOPIC        = os.getenv("OUTPUT_TOPIC", "output-topic")
CONCURRENT_SESSIONS = int(os.getenv("SESSIONS", "50"))
EVENTS_PER_SESSION  = int(os.getenv("EVENTS_PER_SESSION", "20"))
PRODUCE_DELAY       = float(os.getenv("PRODUCE_DELAY", "0.0"))   # seconds between events
CONSUMER_TIMEOUT    = int(os.getenv("CONSUMER_TIMEOUT", "30"))   # max wait for responses

TOTAL_EVENTS = CONCURRENT_SESSIONS * EVENTS_PER_SESSION

# ---------------------------------------------------------------------------
# Shared state (thread-safe)
# ---------------------------------------------------------------------------
send_times: dict[tuple, float] = {}
recv_times: dict[tuple, float] = {}
errors: list[str] = []

send_lock   = threading.Lock()
recv_lock   = threading.Lock()
errors_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Producer worker
# ---------------------------------------------------------------------------
def produce_session(session_id: str, n_events: int, delay: float) -> None:
    producer = Producer({
        "bootstrap.servers": KAFKA_BROKER,
        "linger.ms": 0,
        "acks": "all",
    })
    for seq in range(1, n_events + 1):
        event = {"session_id": session_id, "seq": seq, "x_t": float(seq * 10)}
        ts = time.time()
        try:
            producer.produce(INPUT_TOPIC, key=session_id, value=json.dumps(event))
            producer.flush()
            with send_lock:
                send_times[(session_id, seq)] = ts
        except Exception as exc:
            with errors_lock:
                errors.append(f"produce error [{session_id}:{seq}] {exc}")
        if delay > 0:
            time.sleep(delay)


# ---------------------------------------------------------------------------
# Consumer worker
# ---------------------------------------------------------------------------
def consume_output(total_expected: int, timeout: int) -> int:
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": f"stress-test-{int(time.time())}",
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([OUTPUT_TOPIC])
    consumer.poll(2.0)  # trigger partition assignment

    received = 0
    deadline = time.time() + timeout

    while received < total_expected and time.time() < deadline:
        msg = consumer.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                with errors_lock:
                    errors.append(f"consume error: {msg.error()}")
            continue
        try:
            result = json.loads(msg.value().decode("utf-8"))
            key = (result["session_id"], result["seq"])
            with recv_lock:
                recv_times[key] = time.time()
            received += 1
        except Exception as exc:
            with errors_lock:
                errors.append(f"parse error: {exc}")

    consumer.close()
    return received


# ---------------------------------------------------------------------------
# Machine specs
# ---------------------------------------------------------------------------
def get_machine_specs() -> dict:
    specs: dict = {}
    try:
        with open("/proc/cpuinfo") as f:
            lines = f.readlines()
        specs["cpu_model"] = next(
            (l.split(":")[1].strip() for l in lines if "model name" in l), "unknown"
        )
        specs["cpu_cores"] = sum(1 for l in lines if l.strip().startswith("processor"))
    except Exception:
        specs["cpu_model"] = "unknown"
        specs["cpu_cores"] = "unknown"
    try:
        with open("/proc/meminfo") as f:
            lines = f.readlines()
        mem_kb = int(next(l for l in lines if "MemTotal" in l).split()[1])
        specs["memory_gb"] = round(mem_kb / 1024 / 1024, 1)
    except Exception:
        specs["memory_gb"] = "unknown"
    return specs


# ---------------------------------------------------------------------------
# Percentile helper
# ---------------------------------------------------------------------------
def percentile(data: list[float], p: float) -> float:
    if not data:
        return 0.0
    idx = max(0, min(int(len(data) * p / 100), len(data) - 1))
    return data[idx]


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def run_stress_test() -> None:
    timestamp  = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_dir = os.path.dirname(os.path.abspath(__file__))
    report_path = os.path.join(report_dir, f"report_{timestamp}.txt")

    output_lines: list[str] = []

    def log(msg: str = "") -> None:
        print(msg)
        output_lines.append(msg)

    # ------------------------------------------------------------------
    # Header
    # ------------------------------------------------------------------
    log("=" * 64)
    log("   STATEFUL STREAMING MINI-SYSTEM  —  STRESS TEST REPORT")
    log(f"   {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log("=" * 64)

    specs = get_machine_specs()
    log("")
    log("┌─ Machine Specs ─────────────────────────────────────────┐")
    log(f"│  CPU Model  : {specs['cpu_model'][:47]:<47} │")
    log(f"│  CPU Cores  : {str(specs['cpu_cores']):<47} │")
    log(f"│  Memory     : {str(specs['memory_gb']) + ' GB':<47} │")
    log("└─────────────────────────────────────────────────────────┘")

    log("")
    log("┌─ Load Profile ──────────────────────────────────────────┐")
    log(f"│  Concurrent Sessions  : {str(CONCURRENT_SESSIONS):<36} │")
    log(f"│  Events per Session   : {str(EVENTS_PER_SESSION):<36} │")
    log(f"│  Total Events         : {str(TOTAL_EVENTS):<36} │")
    log(f"│  Produce Delay        : {str(PRODUCE_DELAY) + 's / event / session':<36} │")
    log(f"│  Consumer Timeout     : {str(CONSUMER_TIMEOUT) + 's':<36} │")
    log(f"│  Kafka Broker         : {KAFKA_BROKER:<36} │")
    log("└─────────────────────────────────────────────────────────┘")

    # ------------------------------------------------------------------
    # Start consumer BEFORE producers (capture all output messages)
    # ------------------------------------------------------------------
    log("")
    log("[1/3] Starting consumer (waiting for partition assignment)...")
    consumer_result: dict = {"received": 0}

    def consumer_thread_fn() -> None:
        consumer_result["received"] = consume_output(TOTAL_EVENTS, CONSUMER_TIMEOUT)

    c_thread = threading.Thread(target=consumer_thread_fn, daemon=True)
    c_thread.start()
    time.sleep(2.5)  # let Kafka assign partitions

    # ------------------------------------------------------------------
    # Launch all producer threads concurrently
    # ------------------------------------------------------------------
    log(f"[2/3] Launching {CONCURRENT_SESSIONS} concurrent producer sessions...")
    producer_threads = []
    for i in range(CONCURRENT_SESSIONS):
        sid = f"stress-{i:04d}"
        t = threading.Thread(
            target=produce_session,
            args=(sid, EVENTS_PER_SESSION, PRODUCE_DELAY),
        )
        producer_threads.append(t)

    test_start    = time.time()
    produce_start = time.time()
    for t in producer_threads:
        t.start()
    for t in producer_threads:
        t.join()
    produce_end = time.time()

    log(f"[3/3] All events sent — waiting for responses (up to {CONSUMER_TIMEOUT}s)...")
    c_thread.join(timeout=CONSUMER_TIMEOUT + 5)
    test_end = time.time()

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------
    total_duration   = test_end - test_start
    produce_duration = produce_end - produce_start
    received         = consumer_result["received"]
    success_count    = len(recv_times)
    error_count      = len(errors)
    lost_count       = TOTAL_EVENTS - received

    latencies: list[float] = sorted(
        (recv_times[k] - send_times[k]) * 1000
        for k in recv_times
        if k in send_times
    )

    p50 = percentile(latencies, 50)
    p95 = percentile(latencies, 95)
    p99 = percentile(latencies, 99)
    avg_lat = statistics.mean(latencies) if latencies else 0.0
    min_lat = latencies[0]  if latencies else 0.0
    max_lat = latencies[-1] if latencies else 0.0

    input_throughput  = len(send_times) / produce_duration  if produce_duration  > 0 else 0.0
    output_throughput = received        / total_duration     if total_duration    > 0 else 0.0
    success_rate      = 100.0 * success_count / TOTAL_EVENTS if TOTAL_EVENTS > 0 else 0.0

    # ------------------------------------------------------------------
    # Report
    # ------------------------------------------------------------------
    log("")
    log("┌─ Results ───────────────────────────────────────────────┐")
    log(f"│  Total Test Duration   : {total_duration:.2f}s{'':<32} │".replace(
        f"│  Total Test Duration   : {total_duration:.2f}s{'':<32} │",
        f"│  Total Test Duration   : {f'{total_duration:.2f}s':<36} │"
    ))
    log(f"│  Produce Duration      : {f'{produce_duration:.2f}s':<36} │")
    log(f"│  Events Sent           : {str(len(send_times)):<36} │")
    log(f"│  Events Received       : {str(received):<36} │")
    log(f"│  Success Count         : {str(success_count):<36} │")
    log(f"│  Error Count           : {str(error_count):<36} │")
    log(f"│  Lost / Timeout        : {str(lost_count):<36} │")
    log(f"│  Success Rate          : {f'{success_rate:.1f}%':<36} │")
    log("├─ Throughput ────────────────────────────────────────────┤")
    log(f"│  Input  (produce)      : {f'{input_throughput:.1f} events/sec':<36} │")
    log(f"│  Output (consume)      : {f'{output_throughput:.1f} events/sec':<36} │")
    log("├─ Latency (end-to-end, ms) ──────────────────────────────┤")
    if latencies:
        log(f"│  Min                   : {f'{min_lat:.2f} ms':<36} │")
        log(f"│  Avg                   : {f'{avg_lat:.2f} ms':<36} │")
        log(f"│  p50                   : {f'{p50:.2f} ms':<36} │")
        log(f"│  p95                   : {f'{p95:.2f} ms':<36} │")
        log(f"│  p99                   : {f'{p99:.2f} ms':<36} │")
        log(f"│  Max                   : {f'{max_lat:.2f} ms':<36} │")
    else:
        log("│  No latency data collected.                             │")
    log("└─────────────────────────────────────────────────────────┘")

    # ------------------------------------------------------------------
    # Bottleneck analysis
    # ------------------------------------------------------------------
    log("")
    log("┌─ Bottleneck Analysis ───────────────────────────────────┐")
    if error_count > 0:
        bottleneck = "Errors detected — broker/network instability likely."
    elif lost_count > TOTAL_EVENTS * 0.05:
        bottleneck = "Significant message loss — worker backpressure or consumer timeout."
    elif input_throughput > output_throughput * 1.5:
        bottleneck = "Worker processing is the bottleneck (produce >> consume)."
    elif p99 > 1000:
        bottleneck = "High tail latency (p99 > 1s) — Redis or broker contention."
    elif p95 > 500:
        bottleneck = "Moderate tail latency (p95 > 500ms) — consider worker scaling."
    else:
        bottleneck = "No clear bottleneck — system handled load within normal limits."
    log(f"│  {bottleneck:<57} │")
    log("└─────────────────────────────────────────────────────────┘")

    # ------------------------------------------------------------------
    # Errors sample
    # ------------------------------------------------------------------
    if errors:
        log("")
        log("┌─ Errors (first 5) ──────────────────────────────────────┐")
        for e in errors[:5]:
            log(f"│  {e[:57]:<57} │")
        if len(errors) > 5:
            log(f"│  ... and {len(errors) - 5} more.{'':<43} │")
        log("└─────────────────────────────────────────────────────────┘")

    log("")
    log("=" * 64)

    # ------------------------------------------------------------------
    # Save report
    # ------------------------------------------------------------------
    with open(report_path, "w") as f:
        f.write("\n".join(output_lines) + "\n")

    print(f"\n  Report saved → {report_path}")


if __name__ == "__main__":
    run_stress_test()
