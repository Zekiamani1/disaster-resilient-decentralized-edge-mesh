"""Voice packet bounds and alert deduplication without sockets or Docker."""

import unittest
import struct
import time

from agent.services import EmergencyServices, VOICE_HEADER, encode_voice_frame


class EmergencyServiceTests(unittest.TestCase):
    def test_voice_frame_bounds_and_receiver(self):
        packet = encode_voice_frame(10, 2, b"a" * 80)
        service = EmergencyServices("10.10.0.1")
        service._receive_voice(packet, ("10.10.0.2", 10000))
        self.assertEqual(service.voice_frames[-1]["sequence"], 2)
        self.assertEqual(len(service.voice_frames), 1)
        with self.assertRaisesRegex(ValueError, "1..80"):
            encode_voice_frame(10, 3, b"a" * 81)
        self.assertEqual(len(packet), VOICE_HEADER.size + 80)

    def test_alerts_are_deduplicated(self):
        service = EmergencyServices("10.10.0.1")
        packet = b'{"alert_id":"a1","message":"Help"}'
        service._receive_alert(packet, ("10.10.0.2", 10001))
        service._receive_alert(packet, ("10.10.0.2", 10001))
        self.assertEqual(len(service.alerts), 1)

    def test_probe_frame_records_one_way_latency(self):
        service = EmergencyServices("10.10.0.1")
        frame = b"EMPR" + struct.pack("!d", time.monotonic() - 0.01) + bytes(68)
        service._receive_voice(encode_voice_frame(3, 1, frame), ("10.10.0.2", 10000))
        self.assertGreaterEqual(service.voice_frames[-1]["probe_latency_ms"], 0)

    def test_signed_voice_rejects_tampering_and_replay(self):
        service = EmergencyServices("10.10.0.1", auth_key=b"shared-key")
        packet = encode_voice_frame(7, 1, b"voice", auth_key=b"shared-key")
        service._receive_voice(packet, ("10.10.0.2", 10000))
        service._receive_voice(packet, ("10.10.0.2", 10000))
        self.assertEqual(len(service.voice_frames), 1)
        service._receive_voice(packet[:-1] + b"x", ("10.10.0.2", 10000))
        self.assertEqual(len(service.voice_frames), 1)

    def test_signed_alert_rejects_modified_content(self):
        sent = []
        sender = EmergencyServices("10.10.0.1", auth_key=b"shared-key")
        sender._alert_transport = type("Transport", (), {"sendto": lambda self, data, address: sent.append(data)})()
        sender.send_alert("Help", "10.10.0.2")
        receiver = EmergencyServices("10.10.0.2", auth_key=b"shared-key")
        receiver._receive_alert(sent[0].replace(b"Help", b"Nope"), ("10.10.0.1", 10001))
        self.assertEqual(len(receiver.alerts), 0)
        receiver._receive_alert(sent[0], ("10.10.0.1", 10001))
        self.assertEqual(len(receiver.alerts), 1)


if __name__ == "__main__":
    unittest.main()
