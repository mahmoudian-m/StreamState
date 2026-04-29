import os
import json
import time
import redis
from confluent_kafka import Consumer, Producer, KafkaError
from prometheus_client import Counter, Histogram, start_http_server

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "input-topic")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "output-topic")
DEAD_LETTER_TOPIC = os.getenv("DEAD_LETTER_TOPIC", "dead-letter-topic")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
METRICS_PORT = int(os.getenv("METRICS_PORT", 8000))

STATE_PREFIX = "session_state:"

# Prometheus metrics
EVENTS_PROCESSED = Counter(
    "worker_events_processed_total",
    "Total events successfully processed and sent to output topic"
)
EVENTS_DEAD_LETTER = Counter(
    "worker_events_dead_letter_total",
    "Total out-of-order or duplicate events routed to dead-letter topic"
)
EVENTS_ERRORS = Counter(
    "worker_events_errors_total",
    "Total events that failed to process due to an exception"
)
PROCESSING_LATENCY = Histogram(
    "worker_event_processing_duration_seconds",
    "Time spent processing a single event (Redis read + compute + Redis write + produce)",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]
)

# Logging
def log_warning(message):
    print(f"[WARNING] {message}")

# Redis 
r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)

# Kafka consumer setup
consumer_conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'worker-group',
    'auto.offset.reset': 'earliest'
}
consumer = Consumer(consumer_conf)
consumer.subscribe([INPUT_TOPIC])

# Kafka producer setup
producer = Producer({'bootstrap.servers': KAFKA_BROKER})

# exponential moving average Function
def compute_next_y(previous_y: float, x_t: float) -> float:
    y_t = 0.8 * previous_y + 0.2 * x_t
    return round(y_t, 4)

# Process single event
def process_event(event: dict):
    session_id = event["session_id"]
    seq = event["seq"]
    x_t = event["x_t"]

    key = f"{STATE_PREFIX}{session_id}"

    start = time.time()

    # Get last state from Redis
    last_state = r.hgetall(key)

    last_y = float(last_state["y_t"]) if last_state.get("y_t") else 0.0
    last_seq = int(last_state["seq"]) if last_state.get("seq") else 0

    # Out-of-order check
    if seq <= last_seq:
        log_warning(f"Out-of-order event detected for session {session_id}. seq={seq}, last_seq={last_seq}")
        producer.produce(DEAD_LETTER_TOPIC, key=session_id, value=json.dumps(event))
        producer.flush()
        EVENTS_DEAD_LETTER.inc()
        return

    # Compute next state
    y_t = compute_next_y(last_y, x_t)

    # Persist new state in Redis
    r.hset(key, mapping={"y_t": y_t, "seq": seq})

    # Produce to output topic
    output_event = {
        "session_id": session_id,
        "seq": seq,
        "y_t": y_t
    }
    producer.produce(OUTPUT_TOPIC, key=session_id, value=json.dumps(output_event))
    producer.flush()

    PROCESSING_LATENCY.observe(time.time() - start)
    EVENTS_PROCESSED.inc()

    print(f"Processed event: {output_event}")

# Main
def main():
    start_http_server(METRICS_PORT)
    print(f"Worker started... metrics available at http://0.0.0.0:{METRICS_PORT}/metrics")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"Consumer error: {msg.error()}")
                    continue

            try:
                event = json.loads(msg.value().decode("utf-8"))
                process_event(event)
            except Exception as e:
                log_warning(f"Failed to process message: {e}")
                producer.produce(DEAD_LETTER_TOPIC, key=None, value=msg.value())
                producer.flush()
                EVENTS_ERRORS.inc()
    except KeyboardInterrupt:
        print("Worker shutting down...")
    finally:
        producer.flush(timeout=10)
        consumer.close()

if __name__ == "__main__":
    main()
