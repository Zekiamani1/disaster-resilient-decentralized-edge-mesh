"""Deterministic baseline policy and report checks without Docker."""

import unittest

from baseline.policy import choose_executor
from compare_baselines import summarize, validate_response


class BaselineTests(unittest.TestCase):
    def test_master_chooses_lowest_compute_and_queue_cost(self):
        statuses = [
            {"node_id": "node1", "cpu_load": 12, "active_tasks": 2},
            {"node_id": "node4", "cpu_load": 25, "active_tasks": 0},
            {"node_id": "node9", "cpu_load": float("nan"), "active_tasks": 0},
        ]
        self.assertEqual(choose_executor(statuses)["node_id"], "node4")
        with self.assertRaisesRegex(ValueError, "no reachable executor"):
            choose_executor(statuses[2:])

    def test_greedy_must_execute_on_source(self):
        task = {"task_id": "t1", "priority": "SOS"}
        response = {"task_id": "t1", "priority": "SOS", "assigned_node": "node4",
                    "output": {"status": "COMPLETED"}}
        with self.assertRaisesRegex(ValueError, "executor identity mismatch"):
            validate_response("greedy_local", response, task, "node1")

    def test_master_result_must_match_worker(self):
        task = {"task_id": "t1", "priority": "SOS"}
        response = {"baseline": "centralized_k3s", "source_node": "node1",
                    "assigned_node": "node2", "execution": {"task_id": "t1", "priority": "SOS",
                    "assigned_node": "node3", "output": {"status": "COMPLETED"}}}
        with self.assertRaisesRegex(ValueError, "disagree"):
            validate_response("centralized_k3s", response, task, "node1")

    def test_plain_batman_requires_fixed_service_node(self):
        task = {"task_id": "t1", "priority": "SOS"}
        response = {"task_id": "t1", "priority": "SOS", "assigned_node": "node5",
                    "output": {"status": "COMPLETED"}}
        self.assertEqual(validate_response("plain_batman", response, task, "node1"), "node5")
        response["assigned_node"] = "node2"
        with self.assertRaisesRegex(ValueError, "executor identity mismatch"):
            validate_response("plain_batman", response, task, "node1")

    def test_failed_tasks_count_in_completion_denominator(self):
        records = [
            {"phase": "partitioned", "mode": "centralized_k3s", "success": True, "observed_latency_ms": 100},
            {"phase": "partitioned", "mode": "centralized_k3s", "success": False, "observed_latency_ms": 50},
        ]
        row = summarize(records)["partitioned/centralized_k3s"]
        self.assertEqual(row["completion_pct"], 50)
        self.assertEqual(row["mean_latency_ms"], 100)
        self.assertIsNone(row["p99_latency_ms"])


if __name__ == "__main__":
    unittest.main()
