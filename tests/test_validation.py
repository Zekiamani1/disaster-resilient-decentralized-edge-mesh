"""Reject tasks that would hang workers or overflow the UDP lab protocol."""

import unittest

from agent.validation import validate_task


class TaskValidationTests(unittest.TestCase):
    def test_accepts_valid_sos(self):
        task = {"task_id": "sos-1", "priority": "SOS", "complexity": 0.1,
                "qos_weights": {"latency": 1, "reliability": 0, "compute": 0}}
        self.assertIs(validate_task(task), task)

    def test_rejects_nonfinite_and_negative_weights(self):
        base = {"task_id": "sos-1", "priority": "SOS"}
        for weights in (
            {"latency": float("nan"), "reliability": 0, "compute": 1},
            {"latency": -1, "reliability": 1, "compute": 1},
            {"latency": 0, "reliability": 0, "compute": 0},
        ):
            with self.subTest(weights=weights), self.assertRaisesRegex(ValueError, "qos_weights"):
                validate_task({**base, "qos_weights": weights})

    def test_rejects_excessive_work_and_payload(self):
        for task in (
            {"task_id": "t", "priority": "SOS", "complexity": 100},
            {"task_id": "t", "priority": "SOS", "payload": "x" * 5000},
        ):
            with self.subTest(task=list(task)), self.assertRaises(ValueError):
                validate_task(task)


if __name__ == "__main__":
    unittest.main()
