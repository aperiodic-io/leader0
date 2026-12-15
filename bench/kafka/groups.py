"""The three-consumer group smoke (darkfiber#954): a fresh listener on loopback (run.sh),
confluent-kafka-python. Writes three partitions with idempotence, commits, and changes the range
assignment from one member to three and then two."""
import sys
import time
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

config = {
    "bootstrap.servers": sys.argv[1] if len(sys.argv)>1 else "127.0.0.1:9092",
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "PLAIN",
    "sasl.username": "dev",
    "sasl.password": "dev-kafka-token",
}
topic = "groups"
admin = AdminClient(config)
admin.create_topics([NewTopic(topic, 3, 1)], request_timeout=8)[topic].result(12)
producer = Producer({**config, "enable.idempotence": True, "message.timeout.ms": 10000})
reports = []
for p in range(3):
    producer.produce(topic, b"value", partition=p, on_delivery=lambda err, m: reports.append((err, m.offset())))
assert producer.flush(15) == 0 and reports == [(None, 0)] * 3, reports


def member():
    c = Consumer({**config, "group.id": "readers", "enable.auto.commit": False,
                  "session.timeout.ms": 6000, "heartbeat.interval.ms": 1000,
                  "partition.assignment.strategy": "range", "auto.offset.reset": "earliest"})
    c.subscribe([topic])
    return c


def assigned(consumers, expect_records=False):
    committed = set()
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        for c in consumers:
            m = c.poll(0.1)
            if m:
                assert not m.error(), m.error()
                assert expect_records, "replayed a committed record"
                assert m.value() == b"value" and m.offset() == 0
                c.commit(message=m, asynchronous=False)
                committed.add(m.partition())
        parts = [[t.partition for t in c.assignment()] for c in consumers]
        if expect_records and len(committed) != 3:
            continue
        if all(parts) and sorted(sum(parts, [])) == [0, 1, 2]:
            print("assignment", parts, flush=True)
            return
    raise AssertionError(parts)


consumers = [member()]
try:
    assigned(consumers, expect_records=True)
    consumers.extend([member(), member()])
    assigned(consumers)
    consumers.pop().close()
    assigned(consumers)
finally:
    for consumer in consumers:
        consumer.close()
