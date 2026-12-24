import json
import time

from confluent_kafka import KafkaError, KafkaException

from confluent_kafka.admin import (
    AdminClient,
    NewTopic,
    ConfigResource,
    ResourceType
)

from src.streaming.kafka_config import load_kafka_config


class KafkaAdministrationError(RuntimeError):
    pass


def create_admin(config=None):

    settings = load_kafka_config(config)

    return AdminClient({
        "bootstrap.servers": settings["bootstrap_servers"],
        "client.id": "energygrid-admin",
        "socket.timeout.ms": (
            settings["request_timeout_seconds"] * 1000
        )
    })


def create_missing_topics(admin, settings):

    timeout = settings["request_timeout_seconds"]

    metadata = admin.list_topics(timeout=timeout)

    statuses = {}

    for name in settings["topics"].values():

        if name in metadata.topics:

            statuses[name] = "REUSED"

            continue

        topic = NewTopic(
            name,
            num_partitions=settings["partitions"],
            replication_factor=settings["replication_factor"],
            config=settings["topic_config"]
        )

        future = admin.create_topics(
            [topic],
            request_timeout=timeout,
            operation_timeout=timeout
        )[name]

        try:

            future.result(timeout=timeout + 5)

            statuses[name] = "CREATED"

        except KafkaException as error:

            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:

                raise KafkaAdministrationError(
                    f"Topic creation failed: {name}"
                ) from None

            statuses[name] = "REUSED"

    return statuses


def verify_topics(admin, settings):

    timeout = settings["request_timeout_seconds"]

    names = set(settings["topics"].values())

    for attempt in range(5):

        metadata = admin.list_topics(timeout=timeout)

        if names <= set(metadata.topics):

            break

        time.sleep(1)

    else:

        raise KafkaAdministrationError(
            "Expected Kafka topics are unavailable"
        )

    results = {}

    for name in sorted(names):

        topic = metadata.topics[name]

        if topic.error is not None:

            raise KafkaAdministrationError(
                f"Topic metadata error: {name}"
            )

        if set(topic.partitions) != set(
            range(settings["partitions"])
        ):

            raise KafkaAdministrationError(
                f"Partition configuration mismatch: {name}"
            )

        for partition in topic.partitions.values():

            if partition.error is not None:

                raise KafkaAdministrationError(
                    f"Partition metadata error: {name}"
                )

            if len(partition.replicas) != settings["replication_factor"]:

                raise KafkaAdministrationError(
                    f"Replication mismatch: {name}"
                )

            if (
                partition.leader < 0
                or partition.leader not in partition.isrs
            ):

                raise KafkaAdministrationError(
                    f"Partition leader unavailable: {name}"
                )

        resource = ConfigResource(
            ResourceType.TOPIC,
            name
        )

        configurations = admin.describe_configs(
            [resource],
            request_timeout=timeout
        )[resource].result(timeout=timeout + 5)

        for key, expected in settings["topic_config"].items():

            if (
                key not in configurations
                or configurations[key].value != expected
            ):

                raise KafkaAdministrationError(
                    f"Topic configuration mismatch: {name}: {key}"
                )

        results[name] = {
            "partitions": len(topic.partitions),
            "replication_factor": settings["replication_factor"],
            "configuration": "VERIFIED"
        }

    return results


def ensure_topics(config=None):

    settings = load_kafka_config(config)

    admin = create_admin(config)

    statuses = create_missing_topics(
        admin, settings
    )

    results = verify_topics(
        admin, settings
    )

    for name, result in results.items():

        result["status"] = statuses[name]

    return results


def main():

    results = ensure_topics()

    print(json.dumps(results, indent=4))


if __name__ == "__main__":
    main()
