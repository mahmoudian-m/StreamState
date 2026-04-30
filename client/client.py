import json
import os
import time

from confluent_kafka import Consumer, KafkaError, Producer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "127.0.0.1:19092")
INPUT_TOPIC = "input-topic"
OUTPUT_TOPIC = "output-topic"

# Initialize producer
producer = Producer({'bootstrap.servers': KAFKA_BROKER})

# Initialize consumer
consumer = Consumer({
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'client-group',
    'auto.offset.reset': 'latest',
})
consumer.subscribe([OUTPUT_TOPIC])

# Example: multiple sessions
sessions = ["sessionA", "sessionB"]
max_events_per_session = 5
total_events = len(sessions) * max_events_per_session

consumer.poll(2.0)

# --- Produce ---
for session_id in sessions:
    for seq in range(1, max_events_per_session + 1):
        x_t = seq * 10
        event = {
            "session_id": session_id,
            "seq": seq,
            "x_t": x_t
        }
        producer.produce(INPUT_TOPIC, key=session_id, value=json.dumps(event))
        print(f"[SEND] {event}")
        producer.flush()
        time.sleep(0.1)

# --- Consume output ---
print("\n[Waiting for output...]\n")
received = 0
timeout_seconds = 10
deadline = time.time() + timeout_seconds

while received < total_events and time.time() < deadline:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        if msg.error().code() != KafkaError._PARTITION_EOF:
            print(f"[ERROR] {msg.error()}")
        continue
    result = json.loads(msg.value().decode("utf-8"))
    print(f"[RECV] {result}")
    received += 1

if received < total_events:
    print(f"\n[WARN] Only received {received}/{total_events} responses before timeout.")

consumer.close()
