import unittest

from uuid import uuid4

from src.investigation.tools import (
    source_run_from_evidence,
    limited_rows,
)


class EvidenceToolTests(unittest.TestCase):

    def test_valid_operational_identity(self):

        run_id = str(uuid4())

        key = f"ops-main:{run_id}:" + "a" * 64

        self.assertEqual(
            source_run_from_evidence(
                "POSTGRESQL_OPS_MAIN", key
            ),
            run_id,
        )

    def test_invalid_operational_identity(self):

        with self.assertRaises(ValueError):

            source_run_from_evidence(
                "POSTGRESQL_OPS_MAIN",
                "arbitrary-reference",
            )

    def test_nonoperational_source(self):

        self.assertIsNone(
            source_run_from_evidence(
                "SNOWFLAKE",
                "fixture-reference",
            )
        )

    def test_row_limit(self):

        result = limited_rows([
            {"value": n} for n in range(11)
        ])

        self.assertEqual(len(result["rows"]), 10)
        self.assertTrue(result["truncated"])

    def test_no_truncation(self):

        result = limited_rows([{"value": 1}])

        self.assertFalse(result["truncated"])


if __name__ == "__main__":
    unittest.main()
