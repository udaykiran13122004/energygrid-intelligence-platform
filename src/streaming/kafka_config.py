from src.settings import load_config


EXPECTED_TOPICS = {
    "eia_region_data": "energygrid.region.v1",
    "eia_fuel_data": "energygrid.fuel.v1",
    "iem_weather": "energygrid.weather.v1"
}

EXPECTED_TOPIC_CONFIG = {
    "cleanup.policy": "delete",
    "retention.ms": "604800000",
    "retention.bytes": "67108864",
    "segment.bytes": "16777216",
    "min.insync.replicas": "1",
    "message.timestamp.type": "LogAppendTime"
}


def validate_kafka_config(config):

    settings = config["kafka"]

    if settings.get("bootstrap_servers") != "127.0.0.1:19092":

        raise ValueError("Unapproved Kafka endpoint")

    if settings.get("topics") != EXPECTED_TOPICS:

        raise ValueError("Invalid Kafka topic mapping")

    if (
        type(settings.get("partitions")) is not int
        or settings["partitions"] != 3
    ):

        raise ValueError("Invalid partition configuration")

    if (
        type(settings.get("replication_factor")) is not int
        or settings["replication_factor"] != 1
    ):

        raise ValueError("Invalid replication configuration")

    timeout = settings.get("request_timeout_seconds")

    if type(timeout) is not int or not 1 <= timeout <= 60:

        raise ValueError("Invalid Kafka request timeout")

    if settings.get("topic_config") != EXPECTED_TOPIC_CONFIG:

        raise ValueError("Invalid Kafka topic configuration")

    return settings


def load_kafka_config(config=None):

    if config is None:
        config = load_config()

    return validate_kafka_config(config)
