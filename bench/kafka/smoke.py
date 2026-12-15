"""The librdkafka smoke (darkfiber#954): a fresh listener on loopback (run.sh), confluent-kafka-python.
SASL/PLAIN, explicit partition 0, acks all, zstd, idempotence off: ten deliveries at offsets 0-9;
a fetch keeps the key, the value and duplicate headers; a standalone commit of 10 reads back as 10;
admin calls the listener refuses are told 40 (topic settings), 73 (deletion) and 38 (three replicas)."""
import sys
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

config = {
    "bootstrap.servers": sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1:9092",
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "PLAIN",
    "sasl.username": "dev",
    "sasl.password": "dev-kafka-token",
}
topic = "smoke"
admin = AdminClient(config)
admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=8)[topic].result(12)

producer = Producer({**config, "enable.idempotence": False, "acks": "all", "compression.type": "zstd"})
reports = []
headers = [("h", b"one"), ("h", b"two")]
for i in range(10):
    producer.produce(topic, key=b"k%d" % i, value=b"v%d" % i, headers=headers, partition=0,
                     on_delivery=lambda err, m: reports.append((err, m.offset())))
assert producer.flush(15) == 0 and reports == [(None, i) for i in range(10)], reports
print("delivered offsets 0-9", flush=True)

consumer = Consumer({**config, "group.id": "smoke", "enable.auto.commit": False})
consumer.assign([TopicPartition(topic, 0, 0)])
got = []
while len(got) < 10:
    m = consumer.poll(5)
    assert m is not None, "no record within 5 s"
    assert not m.error(), m.error()
    got.append((m.offset(), m.key(), m.value(), m.headers()))
assert got == [(i, b"k%d" % i, b"v%d" % i, headers) for i in range(10)], got
print("fetched keys, values and duplicate headers", flush=True)
consumer.commit(offsets=[TopicPartition(topic, 0, 10)], asynchronous=False)
committed = consumer.committed([TopicPartition(topic, 0)], timeout=10)
assert committed[0].offset == 10, committed
consumer.close()
print("committed 10, read back 10", flush=True)


def refused(future):
    try:
        future.result(12)
    except Exception as e:  # the admin client wraps the KafkaError
        return e.args[0].code()
    raise AssertionError("accepted")


codes = [
    refused(admin.create_topics([NewTopic("isr", 1, 1, config={"min.insync.replicas": "3"})], request_timeout=8)["isr"]),
    refused(admin.delete_topics([topic], request_timeout=8)[topic]),
    refused(admin.create_topics([NewTopic("three", 1, 3)], request_timeout=8)["three"]),
]
assert codes == [KafkaError.INVALID_CONFIG, KafkaError.TOPIC_DELETION_DISABLED, KafkaError.INVALID_REPLICATION_FACTOR], codes
print("refused:", [int(c) for c in codes], flush=True)
