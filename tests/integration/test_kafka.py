import asyncio
import json
from collections.abc import Callable
from datetime import date
from typing import cast
from uuid import uuid4
import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from pydantic import Secret
from testcontainers.community.kafka import KafkaContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy
from dwh_oppfolging.kafka import (
    KafkaConfig,
    create_confluent_avro_deserializer,
    read_kafka_messages,
    read_topic_configuration,
)


pytestmark = pytest.mark.testcontainer


@pytest.fixture(scope="module")
def network():
    with Network() as network:
        yield network


@pytest.fixture(scope="module")
def kafka(network):
    container = KafkaContainer("confluentinc/cp-kafka:7.6.0")
    container.with_network(network).with_network_aliases("kafka")
    container.ports[str(container.port)] = ("127.0.0.1", None)  # pyright: ignore[reportArgumentType]
    with container:
        yield container


@pytest.fixture(scope="module")
def kafka_config(kafka):
    admin = {"bootstrap.servers": kafka.get_bootstrap_server()}
    consumer = admin | {
        "group.id": f"test-{uuid4().hex}",
        "auto.offset.reset": "error",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "enable.partition.eof": True,
        "allow.auto.create.topics": False,
        "queued.max.messages.kbytes": 16384,
        "queued.min.messages": 100000,
    }
    return KafkaConfig(Secret(admin), Secret(consumer), Secret({}))


@pytest.fixture(scope="module")
def schema_registry_url(network, kafka):
    container = DockerContainer("confluentinc/cp-schema-registry:7.6.0")
    container.with_network(network).with_network_aliases("schema-registry")
    container.with_env("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
    container.with_env("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
    container.with_env(
        "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:9092"
    )
    container.with_env("SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR", "1")
    container.ports["8081"] = ("127.0.0.1", None)  # pyright: ignore[reportArgumentType]
    with container:
        HttpWaitStrategy(8081, "/subjects").for_status_code(200).with_startup_timeout(
            120
        ).wait_until_ready(container)
        host = container.get_container_host_ip()
        port = container.get_exposed_port(8081)
        yield f"http://{host}:{port}"


@pytest.fixture(scope="module")
def avro_config(kafka_config, schema_registry_url):
    return kafka_config._replace(
        schemaregistry=Secret({"url": schema_registry_url, "timeout": 10})
    )


@pytest.fixture(scope="module")
def create_topic(kafka_config):
    def create(partitions=3, config=None):
        topic = f"test-{uuid4().hex}"
        with AdminClient(kafka_config.admin.get_secret_value()) as admin:
            futures = admin.create_topics(
                [NewTopic(topic, partitions, 1, config=config or {})],
                request_timeout=30,
            )
            futures[topic].result(timeout=30)
        return topic

    return create


@pytest.fixture(scope="module")
def produce_messages(kafka_config):
    def produce(topic, messages):
        producer = Producer(
            kafka_config.admin.get_secret_value() | {"message.timeout.ms": 30000}
        )
        deliveries = []

        def delivered(error, message):
            deliveries.append(error)

        for partition, key, value in messages:
            producer.produce(
                topic, partition=partition, key=key, value=value, on_delivery=delivered
            )
        assert producer.flush(timeout=30) == 0, "Messages remain undelivered"
        assert len(deliveries) == len(messages)
        assert all(error is None for error in deliveries), deliveries

    return produce


@pytest.fixture(scope="module")
def populated_topic(create_topic, produce_messages):
    topic = create_topic()
    produce_messages(
        topic,
        [(0, b"first", b"hello"), (0, b"second", b""), (1, b"deleted", None)],
    )
    return topic


async def collect_messages(config, topic, partition_offsets=None, auto_assign=True):
    async with asyncio.timeout(30):
        return [
            message
            async for message in read_kafka_messages(
                config, topic, partition_offsets, auto_assign
            )
        ]


def test_read_kafka_messages(kafka_config, populated_topic):
    """Read raw messages through EOF on populated and empty partitions."""
    messages = asyncio.run(collect_messages(kafka_config, populated_topic))
    actual = sorted(
        (message.partition(), message.offset(), message.key(), message.value())
        for message in messages
    )
    assert actual == [
        (0, 0, b"first", b"hello"),
        (0, 1, b"second", b""),
        (1, 0, b"deleted", None),
    ]
    assert all(message.topic() == populated_topic for message in messages)
    assert all(message.error() is None for message in messages)


def test_read_kafka_messages_empty_topic(kafka_config, create_topic):
    """Complete without yielding when every partition is empty."""
    topic = create_topic()
    assert asyncio.run(collect_messages(kafka_config, topic)) == []


@pytest.mark.parametrize(
    "partition_offsets,auto_assign,expected",
    [
        ([(0, 1)], True, [(0, 1), (1, 0)]),
        ([(0, 1)], False, [(0, 1)]),
        ([(0, 2), (1, 1)], False, []),
        (None, False, []),
    ],
    ids=["discover-omitted", "explicit-only", "at-end", "no-assignments"],
)
def test_read_kafka_messages_from_offsets(
    kafka_config, populated_topic, partition_offsets, auto_assign, expected
):
    """Honor next-offset checkpoints and the policy for unspecified partitions."""
    messages = asyncio.run(
        collect_messages(kafka_config, populated_topic, partition_offsets, auto_assign)
    )
    assert sorted((message.partition(), message.offset()) for message in messages) == expected


def test_read_kafka_messages_rejects_unknown_partition(kafka_config, create_topic):
    """Reject checkpoints referring to a partition that does not exist."""
    topic = create_topic(partitions=1)
    with pytest.raises(ValueError, match="Unknown partitions"):
        asyncio.run(collect_messages(kafka_config, topic, [(1, 0)]))


def test_read_topic_configuration(kafka_config, create_topic):
    """Return the diagnostic settings and explicitly configured topic values."""
    topic = create_topic(config={"retention.ms": "3600000", "cleanup.policy": "delete"})

    async def run():
        async with asyncio.timeout(30):
            return await read_topic_configuration(kafka_config, topic)

    config = asyncio.run(run())
    assert config["retention.ms"] == "3600000"
    assert config["cleanup.policy"] == "delete"
    assert set(config) == {
        "cleanup.policy", "retention.ms", "retention.bytes", "delete.retention.ms",
        "min.compaction.lag.ms", "max.compaction.lag.ms", "min.cleanable.dirty.ratio",
        "segment.ms", "segment.bytes",
    }


@pytest.fixture
def avro_messages(avro_config):
    subject_topic = f"avro-{uuid4().hex}"
    fields = [
        {"name": "number", "type": "int"},
        {"name": "day", "type": {"type": "int", "logicalType": "date"}},
    ]
    schemas = [
        {"name": "TestRecord", "type": "record", "fields": fields},
        {
            "name": "TestRecord", "type": "record",
            "fields": fields + [
                {"name": "label", "type": ["null", "string"], "default": None}
            ],
        },
    ]
    records = [
        {"number": 1, "day": date(2026, 1, 1)},
        {"number": 2, "day": date(2026, 7, 1), "label": "new schema"},
    ]
    encoded = []
    with SchemaRegistryClient(avro_config.schemaregistry.get_secret_value()) as registry:
        for schema, record in zip(schemas, records, strict=True):
            schema_text = json.dumps(schema)
            schema_id = registry.register_schema(
                f"{subject_topic}-value", Schema(schema_text, "AVRO")
            )
            constructor = cast(Callable[..., AvroSerializer], AvroSerializer)
            serializer = constructor(
                registry, schema_text, conf={"auto.register.schemas": False}
            )
            payload = serializer(record, SerializationContext(subject_topic, MessageField.VALUE))
            assert isinstance(payload, bytes)
            encoded.append((payload, record, schema_id))
    assert encoded[0][2] != encoded[1][2]
    return encoded


def test_avro_deserializer_uses_writer_schema(avro_config, avro_messages):
    """Decode each writer schema and preserve native dates through one decoder."""
    async def run():
        async with asyncio.timeout(30):
            async with create_confluent_avro_deserializer(avro_config) as deserialize:
                for payload, expected, schema_id in [*avro_messages, avro_messages[0]]:
                    record, writer_schema_id = await deserialize(payload)
                    assert record == expected
                    assert isinstance(record, dict)
                    assert type(record["day"]) is date
                    assert writer_schema_id == schema_id

    asyncio.run(run())


def test_read_and_deserialize_avro(
    avro_config, avro_messages, create_topic, produce_messages
):
    """Read Avro messages from Kafka and decode their records and writer IDs."""
    topic = create_topic(partitions=1)
    produce_messages(
        topic,
        [(0, str(index).encode(), payload) for index, (payload, _, _) in enumerate(avro_messages)],
    )

    async def run():
        async with asyncio.timeout(30):
            async with create_confluent_avro_deserializer(avro_config) as deserialize:
                records = []
                async for message in read_kafka_messages(avro_config, topic):
                    payload = message.value()
                    assert isinstance(payload, bytes)
                    records.append(await deserialize(payload))
                return records

    assert asyncio.run(run()) == [
        (record, schema_id) for _, record, schema_id in avro_messages
    ]
