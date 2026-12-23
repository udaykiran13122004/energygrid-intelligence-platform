# Azure Blob Storage Integration

## Objective

Provide a reliable object storage mirror for historical
energy and weather records using the Azure Blob Storage SDK
and local Azurite emulation.

## Infrastructure

| Component | Configuration |
|---|---|
| Azure Blob SDK | 12.30.3 |
| Azurite | 3.37.0 |
| Docker container | energygrid-azurite |
| Storage account | energygrid |
| Host endpoint | http://127.0.0.1:11000/energygrid |
| Blob container | energygrid-raw |
| Persistent volume | energygrid-azurite-data |
| Memory limit | 512 MiB |
| CPU limit | 1 core |

No paid Azure cloud resources are provisioned.

## Implemented Components

- Configuration and credential validation.
- Private container management.
- Revision-aware object naming.
- Conditional block blob creation.
- SHA-256 metadata and downloaded content verification.
- ETag-aware conditional download.
- Idempotent synchronization.
- Local and remote inventory reconciliation.
- Persistent synchronization evidence.
- Controlled failure recovery.

## Publication Protocol

Each historical publication contains a data file and
its corresponding manifest.

The data file is uploaded and independently verified
before publication of the manifest.

Both files preserve their original relative Raw storage
paths, scope identifiers and revision identifiers.

Existing blobs are never overwritten by the application.
A conflicting existing blob causes verification failure.

## Security Controls

- Credentials are generated locally for the emulator.
- Credential files have mode 600.
- The credential directory has mode 700.
- Credential files are excluded from version control.
- Storage endpoint and account are explicitly validated.
- Public blob containers are rejected.
- Unrecognized blob paths are rejected.
- SDK operation errors are sanitized.
- Docker port publication is restricted to localhost.

## First-Time Emulator Setup

Install the pinned Python dependencies:

```bash
python -m pip install -r requirements.txt
```

For a fresh environment only, generate emulator credentials:

```bash
(
    set -euo pipefail
    umask 077

    mkdir -p .secrets
    chmod 700 .secrets

    test ! -e .secrets/azurite.env
    test ! -L .secrets/azurite.env
    test ! -e .secrets/blob_connection_string
    test ! -L .secrets/blob_connection_string

    key=$(python -c 'import base64,secrets; print(base64.b64encode(secrets.token_bytes(64)).decode())')

    set -C

    printf 'AZURITE_ACCOUNTS=energygrid:%s\n' "$key" \
        > .secrets/azurite.env

    printf 'DefaultEndpointsProtocol=http;AccountName=energygrid;AccountKey=%s;BlobEndpoint=http://127.0.0.1:11000/energygrid;\n' "$key" \
        > .secrets/blob_connection_string

    unset key
)
```

Obtain the pinned Azurite image if it is not already
available locally.

```bash
docker pull mcr.microsoft.com/azure-storage/azurite:3.37.0
```

Create the dedicated persistent volume and container:

```bash
docker volume create \
    --label project=energygrid \
    energygrid-azurite-data

docker run -d \
    --pull never \
    --name energygrid-azurite \
    --label project=energygrid \
    --memory 512m \
    --cpus 1 \
    --publish 127.0.0.1:11000:10000 \
    --mount type=volume,source=energygrid-azurite-data,target=/data \
    --env-file .secrets/azurite.env \
    mcr.microsoft.com/azure-storage/azurite:3.37.0 \
    azurite-blob \
    --blobHost 0.0.0.0 \
    --location /data \
    --silent
```

For an existing container, use docker start instead of
recreating credentials or storage.

## Execution

Synchronize historical Raw publications:

```bash
python -m src.storage.raw_sync
```

Independently reconcile the local and remote storage:

```bash
python -m src.storage.raw_sync --verify-only
```

Execute controlled recovery validation:

```bash
python -m scripts.validate_blob_recovery
```

Synchronization output can be preserved as JSON evidence
under the external audit/blob_storage directory.

## Validated Results

| Metric | Result |
|---|---:|
| Historical records synchronized | 18,886 |
| Raw publications | 8 |
| Permanent blobs | 16 |
| Verified bytes | 3,443,755 |
| Initial blobs created | 16 |
| Blobs created on repeated synchronization | 0 |
| Blobs reused on repeated synchronization | 16 |
| Independently verified blobs | 16 |
| Storage-specific automated tests | 19 |
| Total automated tests passed | 138 |
| Controlled partial publication recovery | Passed |
| Actual content corruption detection | Passed |
| Local Raw file preservation | Passed |

## Operational Limitations

- Validation uses local Azurite, not actual Azure cloud.
- Immutability is enforced by application logic, not
  cloud WORM retention policies.
- Data and manifests are separate blob operations.
- Interrupted publications require reconciliation or
  an idempotent synchronization rerun.
- Individual files are limited to 20,000,000 bytes.
- Emulator credentials are accessible to authorized
  Docker administrators.
- Direct dependencies are pinned; transitive dependencies
  are not fully locked.
- The emulator uses localhost HTTP. Production deployment
  requires a separate secure cloud configuration.

## References

- [Microsoft Azurite documentation](https://learn.microsoft.com/azure/storage/common/storage-install-azurite)
- [Azure Blob Storage Python SDK](https://learn.microsoft.com/python/api/azure-storage-blob/azure.storage.blob)
