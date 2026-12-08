import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import simulate


def completed_response(task_id="run-U-T01", assigned_node="node2"):
    return {
        "task_id": task_id,
        "auction_id": "auction-test",
        "priority": "SOS",
        "coordinator": "node1",
        "assigned_node": assigned_node,
        "winning_qos_score": 75.0,
        "consensus_ms": 350.0,
        "e2e_latency_ms": 600.0,
        "reachable_bidders": ["node1", "node2"],
        "execution": {
            "type": "RESULT",
            "auction_id": "auction-test",
            "task_id": task_id,
            "coordinator_id": "node1",
            "executed_by": assigned_node,
            "output": {"status": "COMPLETED"},
        },
    }


class ResponseValidationTests(unittest.TestCase):
    def test_accepts_matching_completed_result(self):
        simulate.validate_task_response(completed_response(), "run-U-T01", "SOS", "node1")

    def test_rejects_failed_execution(self):
        response = completed_response()
        response["execution"]["output"]["status"] = "FAILED"
        with self.assertRaisesRegex(ValueError, "not COMPLETED"):
            simulate.validate_task_response(response, "run-U-T01", "SOS", "node1")

    def test_rejects_wrong_task_and_executor(self):
        response = completed_response()
        response["execution"]["task_id"] = "another-task"
        with self.assertRaisesRegex(ValueError, "execution.task_id mismatch"):
            simulate.validate_task_response(response, "run-U-T01", "SOS", "node1")
        response = completed_response()
        response["execution"]["executed_by"] = "node3"
        with self.assertRaisesRegex(ValueError, "execution.executed_by mismatch"):
            simulate.validate_task_response(response, "run-U-T01", "SOS", "node1")

    def test_rejects_wrong_auction(self):
        response = completed_response()
        response["execution"]["auction_id"] = "stale-auction"
        with self.assertRaisesRegex(ValueError, "execution.auction_id mismatch"):
            simulate.validate_task_response(response, "run-U-T01", "SOS", "node1")

    def test_rejects_nonfinite_metric(self):
        response = completed_response()
        response["e2e_latency_ms"] = float("nan")
        with self.assertRaisesRegex(ValueError, "finite non-negative"):
            simulate.validate_task_response(response, "run-U-T01", "SOS", "node1")

    def test_workload_records_invalid_result_as_failure(self):
        response = completed_response()
        response["execution"]["output"]["status"] = "FAILED"
        with patch.object(simulate, "submit_task_to_coordinator", return_value=response), patch.object(simulate.time, "sleep"), redirect_stdout(io.StringIO()):
            rows = simulate.run_workload("Unified", "run", "U", num_tasks=1)
        self.assertEqual(len(rows), 1)
        self.assertFalse(rows[0]["success"])
        self.assertIn("not COMPLETED", rows[0]["error"])

    def test_phase_ids_are_distinct(self):
        def submit(coordinator, task_id, priority):
            response = completed_response(task_id, assigned_node=coordinator)
            response["coordinator"] = coordinator
            response["priority"] = priority
            response["execution"]["coordinator_id"] = coordinator
            return response

        with patch.object(simulate, "submit_task_to_coordinator", side_effect=submit), patch.object(simulate.time, "sleep"), redirect_stdout(io.StringIO()):
            unified = simulate.run_workload("Unified", "run", "U", num_tasks=2)
            partitioned = simulate.run_workload("Partitioned", "run", "P", num_tasks=2)
        self.assertEqual(len({row["task_id"] for row in unified + partitioned}), 4)
        self.assertTrue(all(row["success"] for row in unified + partitioned))


class ReadinessTests(unittest.TestCase):
    def test_node_probe_rejects_wrong_bat0_address(self):
        def docker_exec(node, cmd, timeout_s=20):
            if cmd[0] == "curl":
                return json.dumps({"node_id": node, "mesh_ip": simulate.MESH_IPS[node]})
            return "inet 10.10.0.99/24"

        with patch.object(simulate, "docker_exec", side_effect=docker_exec):
            ready, detail = simulate.probe_nodes()
        self.assertFalse(ready)
        self.assertIn("node1: bat0 address missing", detail)

    def test_wait_reports_last_failure_on_timeout(self):
        with patch.object(simulate.time, "monotonic", side_effect=[0.0, 1.0]):
            with self.assertRaisesRegex(RuntimeError, "node2 unavailable"):
                simulate.wait_for_condition("agents", lambda: (False, "node2 unavailable"), timeout_s=0.5)

    def test_partition_probe_requires_internal_links_and_both_cross_directions(self):
        reachable = {link: True for link in simulate.INTRA_CLUSTER_CHECKS}
        reachable.update({link: False for link in simulate.CROSS_CLUSTER_CHECKS})
        with patch.object(simulate, "ping_reachable", side_effect=lambda source, target: reachable[source, target]):
            self.assertTrue(simulate.probe_mesh_state(partitioned=True)[0])
            self.assertFalse(simulate.probe_mesh_state(partitioned=False)[0])
            reachable[("node4", "node5")] = False
            self.assertFalse(simulate.probe_mesh_state(partitioned=True)[0])


class ExperimentLifecycleTests(unittest.TestCase):
    def test_heal_is_attempted_if_partition_phase_fails(self):
        with patch.object(simulate, "wait_for_condition"), patch.object(simulate, "print_mesh_status"), patch.object(simulate, "summarize_phase"), patch.object(simulate, "run_workload", side_effect=[[], RuntimeError("phase failed")]), patch.object(simulate.subprocess, "run") as run, redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(RuntimeError, "phase failed"):
                simulate.main()
        self.assertEqual([call.args[0][-1] for call in run.call_args_list], ["heal", "partition", "heal"])

    def test_report_uses_new_filename_and_preserves_prior_report(self):
        previous_dir = os.getcwd()
        with tempfile.TemporaryDirectory() as temp_dir:
            try:
                os.chdir(temp_dir)
                os.mkdir("results")
                with open("results/telemetry_report.json", "w", encoding="utf-8") as old_report:
                    old_report.write("prior result")
                with patch.object(simulate.uuid, "uuid4") as uuid4, patch.object(simulate, "wait_for_condition"), patch.object(simulate, "print_mesh_status"), patch.object(simulate, "summarize_phase"), patch.object(simulate, "run_workload", return_value=[]), patch.object(simulate.subprocess, "run"), redirect_stdout(io.StringIO()):
                    uuid4.return_value.hex = "123456789abcdef0"
                    simulate.main()
                with open("results/telemetry_report.json", encoding="utf-8") as old_report:
                    self.assertEqual(old_report.read(), "prior result")
                with open("results/telemetry_report_123456789abc.json", encoding="utf-8") as new_report:
                    self.assertEqual(set(json.load(new_report)), {"phase1_unified", "phase2_partitioned"})
            finally:
                os.chdir(previous_dir)


if __name__ == "__main__":
    unittest.main()
