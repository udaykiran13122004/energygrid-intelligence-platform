"""Generate and verify EnergyGrid release manifests."""

import argparse
import hashlib
import io
import json
import re
import tarfile
from pathlib import Path, PurePosixPath

PROJECT = "energygrid-intelligence-platform"

VERSION_PATTERN = re.compile(
    r"(0|[1-9][0-9]*)\."
    r"(0|[1-9][0-9]*)\."
    r"(0|[1-9][0-9]*)"
    r"(-rc\.[1-9][0-9]*)?"
)

FORBIDDEN = frozenset(
    {
        ".git",
        ".secrets",
        ".venv",
        "venv",
        "__pycache__",
        "test-results",
        "htmlcov",
        ".coverage",
    }
)

REQUIRED_FILES = frozenset(
    {
        "README.md",
        ".python-version",
        "requirements.txt",
        "requirements-dev.txt",
        "infra/airflow/requirements.lock.txt",
        "dbt/energygrid/requirements.lock.txt",
        ".github/workflows/ci.yml",
    }
)

MAX_ARCHIVE_BYTES = 50 * 1024 * 1024
MAX_EXTRACTED_BYTES = 250 * 1024 * 1024
MAX_ENTRIES = 10000


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_version(version):
    require(
        isinstance(version, str) and VERSION_PATTERN.fullmatch(version) is not None,
        "Invalid release version",
    )


def validate_commit(commit):
    require(
        isinstance(commit, str) and re.fullmatch(r"[0-9a-f]{40}", commit) is not None,
        "Invalid Git commit identity",
    )


def read_regular_file(path, limit):
    require(
        path.is_file() and not path.is_symlink(),
        f"Invalid release file: {path.name}",
    )

    with path.open("rb") as file:
        content = file.read(limit + 1)

    require(
        len(content) <= limit,
        f"Release file exceeds size limit: {path.name}",
    )

    return content


def sha256(content):
    return hashlib.sha256(content).hexdigest()


def inspect_archive(content, version, commit, destination=None):
    validate_version(version)
    validate_commit(commit)

    prefix = f"energygrid-{version}"

    files = set()
    entries = set()
    total_size = 0

    with tarfile.open(
        fileobj=io.BytesIO(content),
        mode="r:gz",
    ) as archive:
        require(
            archive.pax_headers.get("comment") == commit,
            "Archive commit identity mismatch",
        )

        members = []

        for member in archive:
            require(
                len(members) < MAX_ENTRIES,
                "Archive entry limit exceeded",
            )

            path = PurePosixPath(member.name)

            require(
                not path.is_absolute()
                and ".." not in path.parts
                and bool(path.parts)
                and path.parts[0] == prefix
                and "\\" not in member.name,
                "Unsafe archive path",
            )

            require(
                member.isfile() or member.isdir(),
                "Unsupported archive entry type",
            )

            require(
                str(path) not in entries,
                "Duplicate archive entry",
            )

            entries.add(str(path))

            relative = PurePosixPath(*path.parts[1:])

            require(
                not FORBIDDEN.intersection(relative.parts),
                "Forbidden release path",
            )

            require(
                not any(
                    part.startswith(".env") and part != ".env.example"
                    for part in relative.parts
                ),
                "Forbidden environment file",
            )

            require(
                relative.suffix.lower() not in {".pem", ".key", ".p12", ".pfx"},
                "Forbidden private key file",
            )

            if member.isfile():
                require(
                    len(path.parts) > 1,
                    "Invalid archive root",
                )

                total_size += member.size

                require(
                    total_size <= MAX_EXTRACTED_BYTES,
                    "Extracted size limit exceeded",
                )

                files.add(str(relative))

            members.append(member)

        require(
            REQUIRED_FILES.issubset(files),
            "Required release files missing",
        )

        require(
            bool(files),
            "Empty release archive",
        )

        if destination is not None:
            require(
                not destination.exists() and not destination.is_symlink(),
                "Extraction destination already exists",
            )

            destination.mkdir(mode=0o700)

            archive.extractall(
                destination,
                members=members,
                filter="data",
            )

    return {
        "file_count": len(files),
        "uncompressed_file_bytes": total_size,
    }


def build_manifest(directory, version, commit):
    validate_version(version)
    validate_commit(commit)

    artifact = f"energygrid-{version}.tar.gz"

    content = read_regular_file(
        directory / artifact,
        MAX_ARCHIVE_BYTES,
    )

    inventory = inspect_archive(
        content,
        version,
        commit,
    )

    return {
        "manifest_version": 1,
        "project": PROJECT,
        "release_version": version,
        "git_commit": commit,
        "artifact": artifact,
        "artifact_size_bytes": len(content),
        "sha256": sha256(content),
        "python_version": "3.14.4",
        "release_type": ("release-candidate" if "-rc." in version else "stable"),
        **inventory,
    }


def checksum_content(manifest, manifest_bytes):
    return (
        f"{manifest['sha256']}  {manifest['artifact']}\n"
        f"{sha256(manifest_bytes)}  release-manifest.json\n"
    ).encode()


def generate_release(directory, version, commit):
    manifest_path = directory / "release-manifest.json"
    checksum_path = directory / "SHA256SUMS"

    for path in (manifest_path, checksum_path):
        require(
            not path.exists() and not path.is_symlink(),
            "Release metadata already exists",
        )

    manifest = build_manifest(
        directory,
        version,
        commit,
    )

    content = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")

    with manifest_path.open("xb") as file:
        file.write(content)

    with checksum_path.open("xb") as file:
        file.write(checksum_content(manifest, content))

    return manifest


def verify_release(directory, version, commit, destination=None):
    validate_version(version)
    validate_commit(commit)

    manifest_bytes = read_regular_file(
        directory / "release-manifest.json",
        65536,
    )

    manifest = json.loads(manifest_bytes)

    require(
        isinstance(manifest, dict),
        "Invalid release manifest",
    )

    artifact = f"energygrid-{version}.tar.gz"

    content = read_regular_file(
        directory / artifact,
        MAX_ARCHIVE_BYTES,
    )

    inventory = inspect_archive(
        content,
        version,
        commit,
    )

    expected = {
        "manifest_version": 1,
        "project": PROJECT,
        "release_version": version,
        "git_commit": commit,
        "artifact": artifact,
        "artifact_size_bytes": len(content),
        "sha256": sha256(content),
        "python_version": "3.14.4",
        "release_type": ("release-candidate" if "-rc." in version else "stable"),
        **inventory,
    }

    require(
        manifest == expected,
        "Release manifest or artifact integrity mismatch",
    )

    checksums = read_regular_file(
        directory / "SHA256SUMS",
        65536,
    )

    require(
        checksums
        == checksum_content(
            expected,
            manifest_bytes,
        ),
        "Release checksum mismatch",
    )

    if destination is not None:
        inspect_archive(
            content,
            version,
            commit,
            destination,
        )

    return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "mode",
        choices=("generate", "verify"),
    )
    parser.add_argument("directory", type=Path)
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--extract-to", type=Path)

    args = parser.parse_args()

    try:
        if args.mode == "generate":
            require(
                args.extract_to is None,
                "Extraction requires verify mode",
            )

            result = generate_release(
                args.directory,
                args.version,
                args.commit,
            )
        else:
            result = verify_release(
                args.directory,
                args.version,
                args.commit,
                args.extract_to,
            )

    except (
        OSError,
        ValueError,
        TypeError,
        EOFError,
        tarfile.TarError,
    ) as error:
        print(f"RELEASE VALIDATION FAILED: {error}")
        return 1

    print(json.dumps(result, indent=2, sort_keys=True))
    print(f"PASS: Release {args.mode}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
