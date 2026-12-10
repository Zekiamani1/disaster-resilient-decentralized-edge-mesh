import asyncio
import importlib.util
import sys
import types
import unittest
from unittest.mock import patch


stubs = {}
if importlib.util.find_spec("psutil") is None:
    stubs["psutil"] = types.SimpleNamespace(cpu_percent=lambda interval=None: 0.0)
else:
    import psutil  # Keep the real package registered after the temporary stub context.
if importlib.util.find_spec("icmplib") is None:
    stubs["icmplib"] = types.SimpleNamespace(async_ping=None)
else:
    import icmplib
with patch.dict(sys.modules, stubs):
    from agent.mesh import Mesh, QoSWeights


def make_mesh(**kwargs):
    return Mesh("node1", "10.10.0.1", auction_timeout=0, execution_timeout=0.01, **kwargs)


def proposal(auction_id="auction-a", task_id="task-a", bidder_id="node2", bidder_ip="10.10.0.2", **changes):
    message = {
        "type": "PROPOSE",
        "auction_id": auction_id,
        "task_id": task_id,
        "bidder_id": bidder_id,
        "bidder_ip": bidder_ip,
        "cpu_load": 10.0,
        "queue_len": 0,
        "rtt_ms": 10.0,
        "packet_loss": 0.0,
        "tq": 220,
    }
    message.update(changes)
    return message


class MessageValidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_weights_and_unknown_tq_are_not_treated_as_healthy(self):
        with self.assertRaisesRegex(ValueError, "positive sum"):
            QoSWeights(0, 0, 0).normalized()
        with self.assertRaisesRegex(ValueError, "finite"):
            QoSWeights(float("nan"), 1, 1).normalized()
        mesh = make_mesh()
        with patch("subprocess.check_output", side_effect=FileNotFoundError):
            quality = mesh.get_mesh_originators()
        self.assertEqual(quality["quality_state"], "unknown")
        self.assertIsNone(quality["avg_tq"])

    async def test_signed_message_rejects_tampering_and_replay(self):
        mesh = make_mesh(auth_key=b"lab-test-key")
        data = mesh._encode_udp({"type": "HEARTBEAT", "node_id": "node1", "mesh_ip": "10.10.0.1"})
        self.assertEqual(mesh._decode_udp(data)["type"], "HEARTBEAT")
        with self.assertRaisesRegex(ValueError, "repeated"):
            mesh._decode_udp(data)
        altered = data.replace(b"node1", b"node2")
        with self.assertRaisesRegex(ValueError, "signature"):
            mesh._decode_udp(altered)

    async def test_proposals_are_correlated_validated_and_deduplicated(self):
        mesh = make_mesh()
        mesh._pending_auctions["auction-a"] = {}
        mesh._auction_tasks["auction-a"] = "task-a"
        valid = proposal()
        mesh._handle_propose(valid, ("10.10.0.2", 9999))
        mesh._handle_propose(proposal(cpu_load=15.0), ("10.10.0.2", 9999))
        mesh._handle_propose(proposal(auction_id="other"), ("10.10.0.2", 9999))
        mesh._handle_propose(proposal(task_id="other"), ("10.10.0.2", 9999))
        mesh._handle_propose(proposal(cpu_load=float("nan")), ("10.10.0.2", 9999))
        mesh._handle_propose(proposal(), ("10.10.0.3", 9999))
        self.assertEqual(list(mesh._pending_auctions["auction-a"]), ["node2"])
        self.assertEqual(mesh._pending_auctions["auction-a"]["node2"]["cpu_load"], 15.0)

    async def test_result_must_match_auction_task_and_selected_executor(self):
        mesh = make_mesh()
        future = asyncio.get_running_loop().create_future()
        mesh._pending_results["auction-a"] = future
        mesh._expected_results["auction-a"] = ("task-a", "node2", "10.10.0.2")
        result = {
            "type": "RESULT", "auction_id": "auction-a", "task_id": "task-a",
            "coordinator_id": "node1", "executed_by": "node2", "executor_ip": "10.10.0.2",
            "output": {"status": "COMPLETED"},
        }
        for changed, source in (
            ({"auction_id": "other"}, "10.10.0.2"),
            ({"task_id": "other"}, "10.10.0.2"),
            ({"executed_by": "node3"}, "10.10.0.2"),
            ({}, "10.10.0.3"),
        ):
            mesh._handle_result({**result, **changed}, (source, 9999))
            self.assertFalse(future.done())
        mesh._handle_result(result, ("10.10.0.2", 9999))
        self.assertIs(future.result(), result)


class AwardTests(unittest.IsolatedAsyncioTestCase):
    async def test_duplicate_awards_share_one_execution_and_resend_result(self):
        executions = 0

        async def handler(task):
            nonlocal executions
            executions += 1
            await asyncio.sleep(0)
            return {"status": "COMPLETED"}

        mesh = make_mesh(task_handler=handler)
        sent = []
        mesh._send_udp = lambda message, target: sent.append((message, target))
        task = {"task_id": "task-a", "priority": "SOS"}
        award = {
            "type": "AWARD", "auction_id": "auction-a", "task_id": "task-a",
            "coordinator_id": "node4", "coordinator_ip": "10.10.0.4", "task": task,
        }
        await asyncio.gather(
            mesh._handle_award(award, ("10.10.0.4", 9999)),
            mesh._handle_award(award, ("10.10.0.4", 9999)),
        )
        await mesh._handle_award({**award, "auction_id": "auction-b"}, ("10.10.0.4", 9999))
        self.assertEqual(executions, 1)
        self.assertEqual(mesh.completed_tasks, 1)
        self.assertEqual([message["output"]["status"] for message, _ in sent], ["COMPLETED"] * 3)
        self.assertEqual(sent[-1][0]["auction_id"], "auction-b")

        await mesh._handle_award({**award, "task": {**task, "priority": "STATUS_UPDATE"}}, ("10.10.0.4", 9999))
        self.assertEqual(executions, 1)
        self.assertEqual(sent[-1][0]["output"]["status"], "CONFLICT")


class CoordinatorTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_request_after_award_stays_uncertain(self):
        mesh = Mesh("node1", "10.10.0.1", auction_timeout=0, execution_timeout=1)
        award_sent = asyncio.Event()
        awards = []

        def send(message, target):
            if message["type"] == "AWARD":
                awards.append(message)
                award_sent.set()

        mesh._send_udp = send
        task = {"task_id": "task-cancel", "priority": "SOS"}
        request = asyncio.create_task(mesh.distribute_task(task))
        await asyncio.wait_for(award_sent.wait(), timeout=1)
        request.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await request
        with self.assertRaisesRegex(RuntimeError, "outcome unknown"):
            await mesh.distribute_task(task)
        self.assertEqual(len(awards), 1)

    async def test_full_cnp_flow_recovers_dropped_result_without_reexecution(self):
        executions = 0
        result_sends = 0

        async def handler(task):
            nonlocal executions
            executions += 1
            return {"status": "COMPLETED"}

        coordinator = Mesh(
            "node1", "10.10.0.1", auction_timeout=0.02, execution_timeout=0.05,
            qos_scorer=lambda bid, task: 100 if bid["bidder_id"] == "node2" else 1,
        )
        executor = Mesh("node2", "10.10.0.2", task_handler=handler)

        async def link_qos(target_ip):
            return {"rtt_ms": 5.0, "packet_loss": 0.0, "tq": 220}

        executor.measure_link_qos = link_qos

        def send_from_coordinator(message, target):
            if message["type"] == "CFP":
                asyncio.create_task(executor._handle_cfp(message, (coordinator.mesh_ip, 9999)))
            elif message["type"] == "AWARD":
                asyncio.create_task(executor._handle_award(message, (coordinator.mesh_ip, 9999)))

        def send_from_executor(message, target):
            nonlocal result_sends
            if message["type"] == "PROPOSE":
                coordinator._handle_propose(message, (executor.mesh_ip, 9999))
            elif message["type"] == "RESULT":
                result_sends += 1
                if result_sends > 1:
                    coordinator._handle_result(message, (executor.mesh_ip, 9999))

        coordinator._send_udp = send_from_coordinator
        executor._send_udp = send_from_executor
        response = await coordinator.distribute_task({"task_id": "task-flow", "priority": "SOS"})
        self.assertEqual(response["assigned_node"], "node2")
        self.assertEqual(response["execution"]["auction_id"], response["auction_id"])
        self.assertEqual(executions, 1)
        self.assertEqual(result_sends, 2)

    async def test_lost_result_does_not_award_second_executor(self):
        mesh = make_mesh()
        sent = []

        def send(message, target):
            sent.append((message, target))
            if message["type"] == "CFP":
                mesh._handle_propose(proposal(message["auction_id"], message["task_id"]), ("10.10.0.2", 9999))

        mesh._send_udp = send
        task = {"task_id": "task-a", "priority": "SOS"}
        with self.assertRaisesRegex(RuntimeError, "outcome unknown"):
            await mesh.distribute_task(task)
        awards = [(message, target) for message, target in sent if message["type"] == "AWARD"]
        self.assertEqual(len(awards), 2)
        self.assertEqual(awards[0][1], awards[1][1])
        self.assertEqual(awards[0][0]["auction_id"], awards[1][0]["auction_id"])
        with self.assertRaisesRegex(RuntimeError, "outcome unknown"):
            await mesh.distribute_task(task)
        self.assertEqual(len([message for message, _ in sent if message["type"] == "AWARD"]), 2)

    async def test_retry_same_executor_recovers_lost_first_result(self):
        mesh = make_mesh()
        sent = []

        def send(message, target):
            sent.append((message, target))
            if message["type"] == "AWARD" and len([item for item, _ in sent if item["type"] == "AWARD"]) == 2:
                mesh._handle_result({
                    "type": "RESULT", "auction_id": message["auction_id"], "task_id": message["task_id"],
                    "coordinator_id": "node1", "executed_by": "node1", "executor_ip": "10.10.0.1",
                    "output": {"status": "COMPLETED"},
                }, ("10.10.0.1", 9999))

        mesh._send_udp = send
        response = await mesh.distribute_task({"task_id": "task-retry", "priority": "SOS"})
        awards = [message for message, _ in sent if message["type"] == "AWARD"]
        self.assertEqual(len(awards), 2)
        self.assertEqual(awards[0]["auction_id"], awards[1]["auction_id"])
        self.assertEqual(response["execution"]["output"]["status"], "COMPLETED")

    async def test_valid_result_is_cached_and_task_id_conflict_is_rejected(self):
        mesh = make_mesh()
        sent = []

        def send(message, target):
            sent.append((message, target))
            if message["type"] == "AWARD":
                mesh._handle_result({
                    "type": "RESULT", "auction_id": message["auction_id"], "task_id": message["task_id"],
                    "coordinator_id": "node1", "executed_by": "node1", "executor_ip": "10.10.0.1",
                    "output": {"status": "COMPLETED"},
                }, ("10.10.0.1", 9999))

        mesh._send_udp = send
        task = {"task_id": "task-a", "priority": "SOS"}
        response = await mesh.distribute_task(task)
        self.assertEqual(response["execution"]["output"]["status"], "COMPLETED")
        self.assertEqual(await mesh.distribute_task(task), response)
        self.assertEqual(len([message for message, _ in sent if message["type"] == "AWARD"]), 1)
        with self.assertRaisesRegex(ValueError, "different task data"):
            await mesh.distribute_task({"task_id": "task-a", "priority": "STATUS_UPDATE"})


if __name__ == "__main__":
    unittest.main()
