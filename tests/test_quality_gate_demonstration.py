import unittest


class TestQualityGateDemonstration(unittest.TestCase):
    def test_intentional_quality_gate_failure(self):
        self.fail("Intentional CI quality gate demonstration")
