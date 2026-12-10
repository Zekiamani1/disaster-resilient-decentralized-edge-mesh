"""Deterministic checks for scenario connectivity and benchmark estimators."""

import unittest
import subprocess
import json
from unittest.mock import patch

from experiments.scenarios import LINKS, SCENARIOS, apply, components, probe, restore
from experiments.stats import nearest_rank, summarize, wilson_95
from research_benchmark import batman_delta, collect_voice_probe, signaling_delta


class ScenarioTests(unittest.TestCase):
    def test_four_partition_patterns_have_expected_components(self):
        self.assertEqual(len(LINKS), 12)
        self.assertEqual(len(SCENARIOS) - 1, 4)
        self.assertEqual([len(components(name)) for name in SCENARIOS], [1, 1, 2, 3, 3])

    def test_probe_rejects_cross_component_reachability(self):
        group_for = {node: index for index, group in enumerate(components("split")) for node in group}
        with patch("experiments.scenarios.ping_reachable", side_effect=lambda a, b: group_for[a] == group_for[b]):
            self.assertTrue(probe("split")[0])
        with patch("experiments.scenarios.ping_reachable", return_value=True):
            self.assertFalse(probe("split")[0])

    def test_probe_tolerates_transient_ping_loss_but_rejects_persistent_gap(self):
        group_for = {node: index for index, group in enumerate(components("split")) for node in group}
        attempts = {}

        def intermittent(source, target):
            pair = (source, target)
            attempts[pair] = attempts.get(pair, 0) + 1
            return group_for[source] == group_for[target] and attempts[pair] >= 2

        with patch("experiments.scenarios.ping_reachable", side_effect=intermittent):
            self.assertTrue(probe("split")[0])
        with patch("experiments.scenarios.ping_reachable", return_value=False):
            ready, detail = probe("split")
        self.assertFalse(ready)
        self.assertIn("expected up", detail)

    def test_isolation_detaches_failed_links_and_restore_reattaches_them(self):
        with patch("experiments.scenarios.docker_exec") as run:
            apply("isolate_node1", 2)
            calls = [(call.args[0], call.args[1]) for call in run.call_args_list]
            for index in SCENARIOS["isolate_node1"]:
                for node, iface in LINKS[index]:
                    self.assertLess(
                        calls.index((node, ["ip", "link", "set", "dev", iface, "nomaster"])),
                        calls.index((node, ["ip", "link", "set", "dev", iface, "down"])),
                    )

        with patch("experiments.scenarios.docker_exec") as run:
            restore()
            calls = [(call.args[0], call.args[1]) for call in run.call_args_list]
            for index in SCENARIOS["isolate_node1"]:
                for node, iface in LINKS[index]:
                    self.assertTrue(any(
                        called_node == node and called_cmd[-1] == iface
                        and "master bat0" in called_cmd[2]
                        for called_node, called_cmd in calls
                    ))


class MetricTests(unittest.TestCase):
    def test_voice_receiver_can_be_observed_outside_isolated_mesh(self):
        class FailedQuery:
            def result(self):
                raise subprocess.CalledProcessError(1, ["python3", "-m", "agent.voice_probe"],
                    output='File "/app/agent/voice_probe.py"\n    with opener.open(')

        frames = {"frames": [{"sequence": 0, "probe_latency_ms": 12.5},
                              {"sequence": 1, "probe_latency_ms": 13.5}]}
        with patch("research_benchmark.docker_exec", return_value=json.dumps(frames)) as run:
            result = collect_voice_probe(FailedQuery(), 42, 3)
        self.assertEqual((result["sent"], result["received"], result["packet_loss_pct"]), (3, 2, 33.33))
        self.assertEqual(result["p95_packet_latency_ms"], 13.5)
        self.assertEqual(run.call_args.args[0], "node5")

    def test_voice_send_error_is_not_reported_as_full_send(self):
        class FailedSend:
            def result(self):
                raise subprocess.CalledProcessError(1, ["python3", "-m", "agent.voice_probe"],
                    output='File "/app/agent/voice_probe.py"\n    sock.sendto(')

        result = collect_voice_probe(FailedSend(), 42, 3)
        self.assertIsNone(result["sent"])
        self.assertIsNone(result["received"])

    def test_nearest_rank_and_completion_interval(self):
        self.assertEqual(nearest_rank(list(range(1, 101)), 99), 99)
        self.assertEqual(wilson_95(0, 0), None)
        self.assertEqual(wilson_95(100, 100)[1], 100)

    def test_sos_p99_requires_100_successful_sos_tasks(self):
        rows = [{"success": True, "priority": "SOS", "source_node": "node1",
                 "observed_latency_ms": i} for i in range(1, 101)]
        self.assertEqual(summarize(rows, 1)["p99_sos_task_latency_ms"], 99)
        rows[0]["success"] = False
        summary = summarize(rows, 1)
        self.assertIsNone(summary["p99_sos_task_latency_ms"])
        self.assertEqual(summary["completion_pct"], 99)

    def test_signaling_deltas_sum_nodes_and_keep_message_type(self):
        import simulate
        before = {node: {"packets": {"sent/CFP": 1}, "bytes": {"sent/CFP": 50}} for node in simulate.NODES}
        after = {node: {"packets": {"sent/CFP": 2}, "bytes": {"sent/CFP": 70}} for node in simulate.NODES}
        delta = signaling_delta(before, after)
        self.assertEqual(delta["packets"]["sent/CFP"], 9)
        self.assertEqual(delta["bytes"]["sent/CFP"], 180)

    def test_batman_management_overhead_is_separate(self):
        import simulate
        before = {node: {"mgmt_tx": 10, "mgmt_tx_bytes": 100} for node in simulate.NODES}
        after = {node: {"mgmt_tx": 12, "mgmt_tx_bytes": 180} for node in simulate.NODES}
        self.assertEqual(batman_delta(before, after)["packets"], 18)
        self.assertEqual(batman_delta(before, after)["bytes"], 720)
        after["node9"] = None
        self.assertEqual(batman_delta(before, after)["status"], "unavailable")


if __name__ == "__main__":
    unittest.main()
