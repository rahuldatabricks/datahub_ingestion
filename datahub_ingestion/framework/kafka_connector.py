import json
import logging
import socket
import ssl
from pathlib import Path

from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


def resolve_kafka_connection(runtime_config):
    source = runtime_config["pipeline"]["source"]
    connection_name = source["connection"]

    connections = (
        runtime_config["environment"]
        .get("connections", {})
        .get("kafka", {})
    )

    if connection_name not in connections:
        raise ValueError(
            f"Kafka connection not found: {connection_name}"
        )

    return connections[connection_name]


def load_ca_certificate(connection):
    certificate_path = Path(
        connection["ssl"]["ca_certificate_path"]
    )

    if not certificate_path.is_file():
        raise FileNotFoundError(
            f"Kafka CA certificate not found: {certificate_path}"
        )

    certificate = certificate_path.read_text(
        encoding="utf-8"
    ).strip()

    if "-----BEGIN CERTIFICATE-----" not in certificate:
        raise ValueError("Invalid Kafka CA certificate")

    return certificate


def get_kafka_credentials(connection, dbutils):
    credentials = connection["credentials"]

    username = dbutils.secrets.get(
        scope=credentials["secret_scope"],
        key=credentials["username_key"]
    )

    password = dbutils.secrets.get(
        scope=credentials["secret_scope"],
        key=credentials["password_key"]
    )

    return username, password


def escape_jaas(value):
    return value.replace("\\", "\\\\").replace('"', '\\"')


def get_kafka_options(runtime_config, dbutils):
    connection = resolve_kafka_connection(runtime_config)
    username, password = get_kafka_credentials(connection, dbutils)
    certificate = load_ca_certificate(connection)

    options = {
        "kafka.bootstrap.servers": connection["bootstrap_servers"],
        "kafka.security.protocol": connection["security_protocol"],
        "kafka.sasl.mechanism": connection["sasl_mechanism"],
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.scram."
            "ScramLoginModule required "
            f'username="{escape_jaas(username)}" '
            f'password="{escape_jaas(password)}";'
        ),
        "kafka.ssl.truststore.type": connection["ssl"]["truststore_type"],
        "kafka.ssl.truststore.certificates": certificate,
        "kafka.ssl.endpoint.identification.algorithm": "https"
    }

    for key, value in connection.get("options", {}).items():
        option_key = key if key.startswith("kafka.") else f"kafka.{key}"
        options[option_key] = str(value)

    return options


def create_kafka_consumer(runtime_config, dbutils):
    from confluent_kafka import Consumer

    connection = resolve_kafka_connection(runtime_config)
    username, password = get_kafka_credentials(connection, dbutils)
    certificate = load_ca_certificate(connection)

    pipeline_name = runtime_config["pipeline"]["pipeline"]["name"]

    return Consumer({
        "bootstrap.servers": connection["bootstrap_servers"],
        "security.protocol": connection["security_protocol"],
        "sasl.mechanism": connection["sasl_mechanism"],
        "sasl.username": username,
        "sasl.password": password,
        "ssl.ca.pem": certificate,
        "ssl.endpoint.identification.algorithm": "https",
        "group.id": f"{pipeline_name}_metadata",
        "enable.auto.commit": False,
        "socket.timeout.ms": int(
            connection.get("options", {}).get(
                "request.timeout.ms", 15000
            )
        )
    })


def test_kafka_connection(runtime_config, dbutils):
    connection = resolve_kafka_connection(runtime_config)
    certificate = load_ca_certificate(connection)
    topic = runtime_config["pipeline"]["source"]["topic"]

    servers = connection["bootstrap_servers"].split(",")

    for server in servers:
        host, port = server.strip().rsplit(":", 1)
        port = int(port)

        socket.getaddrinfo(host, port)

        context = ssl.create_default_context(
            cadata=certificate
        )

        with socket.create_connection(
            (host, port),
            timeout=15
        ) as connection_socket:

            with context.wrap_socket(
                connection_socket,
                server_hostname=host
            ):
                logger.info(
                    "Kafka DNS, TCP and SSL checks successful: %s",
                    host
                )

    consumer = create_kafka_consumer(runtime_config, dbutils)

    try:
        metadata = consumer.list_topics(timeout=15)
        topic_metadata = metadata.topics.get(topic)

        if topic_metadata is None:
            raise RuntimeError(
                f"Kafka topic not found or not authorized: {topic}"
            )

        if topic_metadata.error is not None:
            raise RuntimeError(str(topic_metadata.error))

        logger.info(
            "Kafka authentication and topic metadata checks successful: %s",
            topic
        )

        return True

    finally:
        consumer.close()


def get_topic_offsets(runtime_config, dbutils):
    from confluent_kafka import TopicPartition

    topic = runtime_config["pipeline"]["source"]["topic"]
    consumer = create_kafka_consumer(runtime_config, dbutils)

    try:
        metadata = consumer.list_topics(timeout=15)
        topic_metadata = metadata.topics.get(topic)

        if topic_metadata is None:
            raise RuntimeError(
                f"Kafka topic not found or not authorized: {topic}"
            )

        if topic_metadata.error is not None:
            raise RuntimeError(str(topic_metadata.error))

        earliest_offsets = {}
        latest_offsets = {}

        for partition_id in sorted(topic_metadata.partitions):
            partition_metadata = topic_metadata.partitions[partition_id]

            if partition_metadata.error is not None:
                raise RuntimeError(str(partition_metadata.error))

            earliest, latest = consumer.get_watermark_offsets(
                TopicPartition(topic, partition_id),
                timeout=15,
                cached=False
            )

            earliest_offsets[partition_id] = earliest
            latest_offsets[partition_id] = latest

        if not latest_offsets:
            raise RuntimeError(
                f"No partitions found for Kafka topic: {topic}"
            )

        return {
            "topic": topic,
            "earliest_offsets": earliest_offsets,
            "latest_offsets": latest_offsets
        }

    finally:
        consumer.close()


def resolve_batch_offsets(
    runtime_config,
    dbutils,
    checkpoint_offsets=None
):
    source = runtime_config["pipeline"]["source"]
    topic = source["topic"]

    topic_offsets = get_topic_offsets(
        runtime_config,
        dbutils
    )

    earliest_offsets = topic_offsets["earliest_offsets"]
    latest_offsets = topic_offsets["latest_offsets"]

    checkpoint_offsets = {
        int(partition): int(offset)
        for partition, offset in (checkpoint_offsets or {}).items()
    }

    missing_partitions = (
        set(checkpoint_offsets) - set(latest_offsets)
    )

    if missing_partitions:
        raise RuntimeError(
            f"Checkpoint partitions no longer exist: {missing_partitions}"
        )

    initial_offset = source.get("options", {}).get(
        "startingOffsets", "earliest"
    )

    if initial_offset != "earliest":
        raise ValueError(
            "Kafka batch ingestion currently supports "
            "earliest as the initial starting offset"
        )

    ending_offset = source.get("options", {}).get(
        "endingOffsets", "latest"
    )

    if ending_offset != "latest":
        raise ValueError(
            "Kafka batch ingestion currently supports "
            "latest as the ending offset"
        )

    starting_offsets = {}
    ending_offsets = {}

    for partition_id, latest_offset in latest_offsets.items():
        earliest_offset = earliest_offsets[partition_id]

        starting_offset = checkpoint_offsets.get(
            partition_id,
            earliest_offset
        )

        if starting_offset < earliest_offset:
            raise RuntimeError(
                f"Kafka data loss detected. "
                f"Topic: {topic}, "
                f"Partition: {partition_id}, "
                f"Checkpoint: {starting_offset}, "
                f"Earliest available: {earliest_offset}"
            )

        if starting_offset > latest_offset:
            raise RuntimeError(
                f"Kafka checkpoint exceeds latest offset. "
                f"Topic: {topic}, "
                f"Partition: {partition_id}"
            )

        starting_offsets[partition_id] = starting_offset
        ending_offsets[partition_id] = latest_offset

    has_new_data = any(
        starting_offsets[partition_id] < ending_offsets[partition_id]
        for partition_id in starting_offsets
    )

    return {
        "topic": topic,
        "starting_offsets": starting_offsets,
        "ending_offsets": ending_offsets,
        "has_new_data": has_new_data
    }


def format_kafka_offsets(topic, offsets):
    return json.dumps({
        topic: {
            str(partition): int(offset)
            for partition, offset in offsets.items()
        }
    })


def read_kafka_messages(
    spark,
    runtime_config,
    dbutils,
    batch_offsets
):
    source = runtime_config["pipeline"]["source"]
    topic = source["topic"]

    if not batch_offsets["has_new_data"]:
        logger.info(
            "No new Kafka messages available: %s",
            topic
        )
        return None

    options = get_kafka_options(
        runtime_config,
        dbutils
    )

    options["assign"] = json.dumps({
        topic: sorted(batch_offsets["starting_offsets"])
    })

    options["startingOffsets"] = format_kafka_offsets(
        topic,
        batch_offsets["starting_offsets"]
    )

    options["endingOffsets"] = format_kafka_offsets(
        topic,
        batch_offsets["ending_offsets"]
    )

    options["failOnDataLoss"] = "true"

    logger.info("Reading Kafka topic: %s", topic)

    kafka_df = (
        spark.read
        .format("kafka")
        .options(**options)
        .load()
    )

    return kafka_df.select(
        F.col("key").cast("string").alias("_kafka_key"),
        F.col("value").cast("string").alias("_kafka_value"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_timestamp"),
        F.col("timestampType").alias("_kafka_timestamp_type")
    )


def parse_kafka_messages(kafka_df, message_schema):
    if kafka_df is None:
        return None

    if message_schema is None:
        return kafka_df

    return (
        kafka_df
        .withColumn(
            "_parsed_message",
            F.from_json(
                F.col("_kafka_value"),
                message_schema
            )
        )
        .select("*", "_parsed_message.*")
        .drop("_parsed_message")
    )


def read_kafka_stream(spark, runtime_config, dbutils):
    """Create a streaming Kafka DataFrame with the existing raw envelope."""
    source = runtime_config["pipeline"]["source"]
    topic = source["topic"]

    if source.get("execution_mode") != "streaming":
        raise ValueError("Kafka streaming execution mode is required")

    source_options = source.get("options", {})
    options = get_kafka_options(runtime_config, dbutils)

    options["subscribe"] = topic
    options["startingOffsets"] = source_options.get(
        "startingOffsets", "earliest"
    )
    options["failOnDataLoss"] = "true"
    options["maxOffsetsPerTrigger"] = str(
        source_options.get("maxOffsetsPerTrigger", 10000)
    )

    logger.info("Initializing Kafka streaming source: %s", topic)

    kafka_df = (
        spark.readStream
        .format("kafka")
        .options(**options)
        .load()
    )

    return kafka_df.select(
        F.col("key").cast("string").alias("_kafka_key"),
        F.col("value").cast("string").alias("_kafka_value"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_timestamp"),
        F.col("timestampType").alias("_kafka_timestamp_type")
    )
