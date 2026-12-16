from asyncio import wrap_future
from collections.abc import AsyncIterator
from confluent_kafka.aio import AIOConsumer
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.avro import AsyncAvroDeserializer
from confluent_kafka import KafkaError, KafkaException, Message, OFFSET_BEGINNING, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.admin._config import ConfigResource, ConfigEntry
from confluent_kafka.admin._resource import ResourceType
from pydantic import Secret
from typing import NamedTuple, Awaitable, cast, Callable
import json
import struct
from contextlib import asynccontextmanager
from dwh_oppfolging.secret import get_json_secret
from dwh_oppfolging.transforms import bytes_to_sha256_hash, bytes_to_string


_CONFLUENT_MAGIC_BYTE = 0
_CONFLUENT_HEADER_SIZE = 5 # 0 xxxx m..., x:schema id byte, m:message byte


class KafkaConfig(NamedTuple):
    admin: Secret[dict]
    consumer: Secret[dict]
    schemaregistry: Secret[dict]


async def create_kafka_config(
    secret_id: str,
    queued_max_messages_kbytes: int = 16384,
    queued_min_messages: int = 100000,
) -> KafkaConfig:
    secret = await get_json_secret(secret_id)
    admin = {
        "bootstrap.servers": secret.get_secret_value()["KAFKA_BROKERS"],
        "security.protocol": "SSL",
        "ssl.key.pem": secret.get_secret_value()["KAFKA_PRIVATE_KEY"],
        "ssl.certificate.pem": secret.get_secret_value()["KAFKA_CERTIFICATE"],
        "ssl.ca.pem": secret.get_secret_value()["KAFKA_CA"],
        }
    consumer = admin | {
        "group.id": "NOT_USED",
        "auto.offset.reset": "error",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "enable.partition.eof": True,
        "allow.auto.create.topics": False,
        "queued.max.messages.kbytes": queued_max_messages_kbytes,
        "queued.min.messages": queued_min_messages,
    }
    schema = {
        "url": secret.get_secret_value()["KAFKA_SCHEMA_REGISTRY"],
        "basic.auth.user.info": \
            secret.get_secret_value()["KAFKA_SCHEMA_REGISTRY_USER"]
            + ":"
            + secret.get_secret_value()["KAFKA_SCHEMA_REGISTRY_PASSWORD"]
        }
    return KafkaConfig(Secret(admin), Secret(consumer), Secret(schema))


def deserialize_str(data: bytes):
    return bytes_to_string(data)


def deserialize_json(data: bytes):
    deserialized_data = json.loads(data)
    return deserialized_data


def _extract_confluent_schema_id(data: bytes):
    if len(data) < _CONFLUENT_HEADER_SIZE:
         raise ValueError("Confluent header requires at least 5 bytes")
    magic_byte, schema_id = struct.unpack(">bI", data[:_CONFLUENT_HEADER_SIZE])
    if not magic_byte == _CONFLUENT_MAGIC_BYTE:
        raise ValueError(f"Unsupported Confluent magic byte: {magic_byte}")
    return schema_id


def deserialize_confluent_json(data: bytes):
    schema_id = _extract_confluent_schema_id(data)
    return deserialize_json(data[_CONFLUENT_HEADER_SIZE:]), schema_id


def hash_message(message: Message, skip_confluence_header: bool = False):
    value = message.value()
    if not value:
        return None
    if skip_confluence_header:
        return bytes_to_sha256_hash(value[_CONFLUENT_HEADER_SIZE:])
    return bytes_to_sha256_hash(value)


@asynccontextmanager
async def create_confluent_avro_deserializer(kafka_config: KafkaConfig):
    async with AsyncSchemaRegistryClient(
        kafka_config.schemaregistry.get_secret_value()
    ) as schema_client:
        constructor = cast(
            Callable[[AsyncSchemaRegistryClient], Awaitable[AsyncAvroDeserializer]],
            AsyncAvroDeserializer,
        ) # bad typing limitation due to @asyncinit in library
        decoder = await constructor(schema_client)

        async def deserialize(data: bytes):
            writer_schema_id = _extract_confluent_schema_id(data)
            record = await decoder(data)
            return record, writer_schema_id

        yield deserialize


async def read_topic_configuration(conf: KafkaConfig, topic: str):
    """Read information about the topic for debugging purposes
    NOTE: Consumer doesnt necessarily have these permissions."""
    with AdminClient(conf.admin.get_secret_value()) as admin:
        resource = ConfigResource(ResourceType.TOPIC, topic)
        futures = admin.describe_configs([resource], request_timeout=10)
        entries: dict[str, ConfigEntry] = await wrap_future(futures[resource])
        topic_config = {
            name: entries[name].value
            for name in (
                "cleanup.policy",
                "retention.ms",
                "retention.bytes",
                "delete.retention.ms",
                "min.compaction.lag.ms",
                "max.compaction.lag.ms",
                "min.cleanable.dirty.ratio",
                "segment.ms",
                "segment.bytes",
            )
        }
    return topic_config


async def read_kafka_messages(
    conf: KafkaConfig,
    topic: str,
    partition_offsets: list[tuple[int, int]] | None = None,
    auto_assign: bool = True
) -> AsyncIterator[Message]:
    """Reads kafka messages from a single topic by assigning to
    given partitions at given offsets.
    
    If exempt partitions are discovered, assigns
    to them from OFFSET_BEGINNING if auto_assign
    is true.

    NOTE: If you are planning to continue from where you
    last left off, without re-reading messages, send in max(offset)+1.

    Raises:
        ValueError: If a given partition is unknown.
        KafkaException: If Kafka reports a consumption error.

    Yields one raw message at a time. Stops each partition at its first EOF event.
    """

    async with AIOConsumer(conf.consumer.get_secret_value()) as consumer:
        # fetch the partitions of the topic
        metadata = await consumer.list_topics(topic=topic, timeout=10)
        topic_metadata = metadata.topics[topic]
        if topic_metadata.error is not None:
            raise KafkaException(topic_metadata.error)

        partitions = topic_metadata.partitions
        offsets = dict(partition_offsets or ())
        unknown = offsets.keys() - partitions.keys()
        if unknown:
            raise ValueError(f"Unknown partitions for {topic}: {sorted(unknown)}")

        # assign the consumer to a combination of newly discovered
        # and provided partitions
        assignments: list[TopicPartition] = []
        for partition, partition_metadata in partitions.items():
            if partition_metadata.error is not None:
                raise KafkaException(partition_metadata.error)

            if partition in offsets:
                offset = offsets[partition]
            elif auto_assign:
                offset = OFFSET_BEGINNING
            else:
                continue

            assignments.append(TopicPartition(topic, partition, offset))

        if not assignments:
            return

        await consumer.assign(assignments)

        active_partitions = {assignment.partition for assignment in assignments}
        while active_partitions:
            
            message = await consumer.poll(timeout=10)
            
            if message is None:
                continue

            error = message.error()
            
            if error is not None:
                
                partition = message.partition()
                
                if error.code() == KafkaError._PARTITION_EOF:
                    if partition in active_partitions:
                        await consumer.incremental_unassign([TopicPartition(topic, partition)])
                        active_partitions.remove(partition)
                    continue

                failure = KafkaException(error)
                
                if error.code() == KafkaError._AUTO_OFFSET_RESET:
                    # Get some debugging information about the topic if we have permission
                    try:
                        topic_config = str(await read_topic_configuration(conf, topic))
                    except Exception as diagnostic_error:
                        topic_config = (
                            "Topic config unavailable "
                            f"{type(diagnostic_error).__name__}"
                        )
                    failure.add_note(
                        f"Cannot resume {topic} partition {partition} at requested "
                        f"offset {offsets.get(partition, OFFSET_BEGINNING)}. "
                        f"Topic configuration: {topic_config}"
                    )
                    try:
                        watermarks = await consumer.get_watermark_offsets(
                            TopicPartition(topic, partition), timeout=10
                        )
                        failure.add_note(f"Watermark offsets (low, high): {watermarks}")
                    except Exception as diagnostic_error:
                        failure.add_note(
                            f"Watermark lookup failed: {type(diagnostic_error).__name__}"
                        )
                raise failure

            yield message
