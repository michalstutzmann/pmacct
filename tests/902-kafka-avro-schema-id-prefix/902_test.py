from confluent_kafka import Consumer
from library.py.test_params import KModuleParams
from library.py.test_helper import KTestHelper
import pytest
import struct
import time

testParams = KModuleParams(__file__, daemon='nfacctd', ipv4_subnet='192.168.100.')
SCHEMA_ID = 1234


def _read_raw_kafka_message(topic: str, timeout_seconds: int = 60):
    consumer = Consumer({
        'bootstrap.servers': 'localhost:9092',
        'security.protocol': 'PLAINTEXT',
        'group.id': 'schema-id-prefix-test',
        'auto.offset.reset': 'earliest'
    })

    try:
        consumer.subscribe([topic])
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            msg = consumer.poll(1.0)
            if not msg or msg.error():
                continue
            return msg.value()
    finally:
        consumer.close()

    return None


@pytest.mark.ci
@pytest.mark.light
@pytest.mark.nfacctd
@pytest.mark.ipfix
@pytest.mark.ipfix_only
@pytest.mark.ipfixv10
@pytest.mark.avro
def test(test_core):
    th = KTestHelper(testParams, [])
    assert th.spawn_traffic_container('traffic-reproducer-902')

    kafka_topic = testParams.kafka_topics['daisy.flow']
    payload = _read_raw_kafka_message(kafka_topic, 90)
    assert payload is not None
    assert len(payload) > 5
    assert payload[0] == 0x00
    assert struct.unpack('>I', payload[1:5])[0] == SCHEMA_ID

    assert not th.check_regex_in_pmacct_log('ERROR|WARN')
