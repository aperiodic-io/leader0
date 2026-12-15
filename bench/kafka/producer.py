"""Serial flush latency and throughput (darkfiber#954): a fresh listener on loopback (run.sh),
confluent-kafka-python, idempotence off and on in turn."""
import sys
import time
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

config = {
    "bootstrap.servers": sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092",
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "PLAIN",
    "sasl.username": "dev",
    "sasl.password": "dev-kafka-token",
}
admin = AdminClient(config)
print("trial,idempotence,records_per_s,p50_ms,p99_ms")
for trial, enabled in enumerate([False, True, True, False, False, True]):
    topic = f"producer-{trial}"
    admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=8)[topic].result(12)
    producer = Producer({
        **config, "acks": "all", "enable.idempotence": enabled,
        "linger.ms": 5, "message.timeout.ms": 10000,
    })
    times = []
    for batch in range(110):
        replies = []
        start = time.perf_counter()
        for _ in range(64):
            producer.produce(topic, b"x" * 256, partition=0,
                             on_delivery=lambda e, m: replies.append((e, m.offset())))
        assert producer.flush(15) == 0
        elapsed = time.perf_counter() - start
        assert replies == [(None, batch * 64 + i) for i in range(64)], replies
        if batch >= 10:
            times.append(elapsed)
    times.sort()
    print(f"{trial},{enabled},{6400/sum(times):.0f},{1000*times[49]:.2f},{1000*times[98]:.2f}", flush=True)
