from azure.core.exceptions import (
    AzureError,
    ResourceExistsError
)

from azure.storage.blob import BlobServiceClient

from src.storage.blob_config import (
    load_blob_config,
    read_blob_connection_string
)


class BlobStorageError(RuntimeError):
    pass


def create_blob_service(config=None):

    settings = load_blob_config(config)

    connection_string = read_blob_connection_string(
        config
    )

    return BlobServiceClient.from_connection_string(
        connection_string,
        connection_timeout=(
            settings["connection_timeout_seconds"]
        ),
        read_timeout=(
            settings["read_timeout_seconds"]
        ),
        retry_total=settings["retry_total"],
        logging_enable=False
    )


def ensure_raw_container(service, config=None):

    settings = load_blob_config(config)

    name = settings["raw_container"]

    try:

        container = service.get_container_client(name)

        try:

            container.create_container(
                public_access=None
            )

            status = "CREATED"

        except ResourceExistsError:

            status = "REUSED"

        properties = container.get_container_properties()

    except AzureError as error:

        raise BlobStorageError(
            "Blob container operation failed: "
            + type(error).__name__
        ) from None

    if properties.public_access is not None:

        raise BlobStorageError(
            "Public storage containers are not allowed"
        )

    return {
        "container": name,
        "status": status,
        "private": True
    }
