"""Structured evidence and investigation report contracts."""

import hashlib
import json
import math

from dataclasses import dataclass
from datetime import datetime, timezone


SOURCE_SYSTEMS = {
    "MONITORING",
    "OPERATIONS",
    "SNOWFLAKE",
    "DBT",
}

CONFIDENCE_LEVELS = {"LOW", "MEDIUM", "HIGH"}


def require_text(value, field, maximum=800):

    if (
        not isinstance(value, str)
        or not value.strip()
        or value != value.strip()
        or len(value) > maximum
    ):
        raise ValueError(f"Invalid {field}.")

    return value


def validate_json(value, depth=0):

    if depth > 12:
        raise ValueError("JSON nesting limit exceeded.")

    if value is None or type(value) in {
        str, bool, int
    }:
        return

    if type(value) is float:

        if not math.isfinite(value):
            raise ValueError("Non-finite JSON value.")

        return

    if isinstance(value, list):

        for item in value:
            validate_json(item, depth + 1)

        return

    if isinstance(value, dict):

        for key, item in value.items():

            if not isinstance(key, str):
                raise ValueError("JSON keys must be strings.")

            validate_json(item, depth + 1)

        return

    raise ValueError("Unsupported JSON value.")


def canonical_json(value, maximum_bytes=32768):

    validate_json(value)

    content = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")

    if len(content) > maximum_bytes:
        raise ValueError("JSON size limit exceeded.")

    return content


def sha256_json(value):

    return hashlib.sha256(
        canonical_json(value)
    ).hexdigest()


def utc_datetime(value):

    if (
        not isinstance(value, datetime)
        or value.utcoffset() is None
    ):
        raise ValueError("Timezone-aware datetime required.")

    return value.astimezone(timezone.utc)


@dataclass(frozen=True)
class Evidence:

    evidence_key: str
    source_system: str
    source_reference: str
    observed_at: datetime | None
    payload_json: str
    payload_sha256: str

    @classmethod
    def create(
        cls,
        source_system,
        source_reference,
        payload,
        observed_at=None,
    ):

        if source_system not in SOURCE_SYSTEMS:
            raise ValueError("Unsupported evidence source.")

        require_text(
            source_reference, "source_reference", 512
        )

        if not isinstance(payload, dict):
            raise ValueError("Evidence payload must be an object.")

        if observed_at is not None:
            observed_at = utc_datetime(observed_at)

        content = canonical_json(
            payload, maximum_bytes=16384
        )

        payload_hash = hashlib.sha256(content).hexdigest()

        identity = sha256_json({
            "source_system": source_system,
            "source_reference": source_reference,
            "observed_at": (
                observed_at.isoformat()
                if observed_at is not None
                else None
            ),
            "payload_sha256": payload_hash,
        })

        return cls(
            evidence_key="E-" + identity[:20],
            source_system=source_system,
            source_reference=source_reference,
            observed_at=observed_at,
            payload_json=content.decode("utf-8"),
            payload_sha256=payload_hash,
        )

    @property
    def payload(self):

        return json.loads(self.payload_json)

    def model_context(self):

        return {
            "evidence_key": self.evidence_key,
            "source_system": self.source_system,
            "source_reference": self.source_reference,
            "observed_at": (
                self.observed_at.isoformat()
                if self.observed_at is not None
                else None
            ),
            "payload": self.payload,
        }


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        if key in result:
            raise ValueError("Duplicate JSON object key.")

        result[key] = value

    return result


def reject_constant(value):

    raise ValueError("Unsupported JSON constant.")


def parse_model_json(content):

    if (
        not isinstance(content, str)
        or len(content.encode("utf-8")) > 32768
    ):
        raise ValueError("Invalid model response size.")

    value = json.loads(
        content,
        object_pairs_hook=reject_duplicate_keys,
        parse_constant=reject_constant,
    )

    if not isinstance(value, dict):
        raise ValueError("Model response must be a JSON object.")

    validate_json(value)

    return value


def require_fields(item, fields):

    if not isinstance(item, dict):
        raise ValueError("Investigation object must be a JSON object.")

    expected = set(fields)
    actual = set(item)

    missing = sorted(expected - actual)
    unexpected = sorted(actual - expected)

    if missing or unexpected:
        details = []

        if missing:
            details.append("missing fields: " + ", ".join(missing))

        if unexpected:
            details.append("unexpected fields: " + ", ".join(unexpected))

        raise ValueError(
            "Invalid investigation object fields (" +
            "; ".join(details) + ")."
        )


def require_list(value, field, minimum=0, maximum=6):

    if (
        not isinstance(value, list)
        or not minimum <= len(value) <= maximum
    ):
        raise ValueError(f"Invalid {field} list.")

    return value


def validate_references(references, known_evidence):

    require_list(
        references, "evidence references",
        minimum=1, maximum=8,
    )

    for reference in references:

        require_text(reference, "evidence reference", 64)

        if reference not in known_evidence:

            raise ValueError(
                "Unsupported evidence reference."
            )

    if len(set(references)) != len(references):
        raise ValueError("Duplicate evidence reference.")


def validate_analysis(analysis, known_evidence):

    require_fields(
        analysis,
        {
            "observations",
            "hypotheses",
            "missing_evidence",
        },
    )

    for item in require_list(
        analysis["observations"],
        "observations",
        minimum=1,
    ):

        require_fields(
            item, {"statement", "evidence_keys"}
        )

        require_text(item["statement"], "observation")

        validate_references(
            item["evidence_keys"], known_evidence
        )

    for item in require_list(
        analysis["hypotheses"], "hypotheses"
    ):

        require_fields(
            item,
            {"statement", "evidence_keys", "confidence"},
        )

        require_text(item["statement"], "hypothesis")

        if item["confidence"] not in CONFIDENCE_LEVELS:
            raise ValueError("Invalid confidence level.")

        validate_references(
            item["evidence_keys"], known_evidence
        )

    for item in require_list(
        analysis["missing_evidence"], "missing evidence"
    ):

        require_text(item, "missing evidence item")

    canonical_json(analysis)

    return analysis


def validate_recommendations(
    response,
    known_evidence,
):

    require_fields(response, {"recommendations"})

    recommendations = require_list(
        response["recommendations"],
        "recommendations",
    )

    if len(recommendations) > 2:
        raise ValueError(
            "An investigation may contain at most two recommendations."
        )

    for item in recommendations:

        require_fields(
            item,
            {
                "action",
                "evidence_keys",
                "requires_human_approval",
            },
        )

        require_text(item["action"], "recommended action")

        validate_references(
            item["evidence_keys"], known_evidence
        )

        if item["requires_human_approval"] is not True:

            raise ValueError(
                "Investigation actions require human review."
            )

    canonical_json(response)

    return response


def validate_report(report, known_evidence):

    require_fields(
        report,
        {
            "observations",
            "hypotheses",
            "missing_evidence",
            "recommendations",
        },
    )

    validate_analysis(
        {
            key: report[key]
            for key in (
                "observations",
                "hypotheses",
                "missing_evidence",
            )
        },
        known_evidence,
    )

    validate_recommendations(
        {"recommendations": report["recommendations"]},
        known_evidence,
    )

    canonical_json(report)

    return report
