import json
from pathlib import Path
import tempfile
import time
import unittest

from ownedlab.engine import Config, Engine
from ownedlab.mock_server import MockServer
from ownedlab.storage import DeviceFile, DeviceOwnedElsewhere
from ownedlab.transport import LoopbackBackend


class OwnerModelTests(unittest.TestCase):
    def run_engine(self, base, remote, name="run", workers=8, tasks=80):
        engine = Engine(Config(workers, tasks, min(4, workers), 3),
                        Path(base) / "devices", Path(base) / name,
                        lambda owner: LoopbackBackend(remote.endpoint, owner, 3)).start()
        self.assertTrue(engine.wait(15))
        return engine

    def test_persistent_identity_and_keepalive_ownership(self):
        with tempfile.TemporaryDirectory() as base, MockServer(.02) as remote:
            first = self.run_engine(base, remote)
            a = first.snapshot()
            self.assertEqual((a["completed"], a["ok"], a["registered"], a["reused"]), (80, 80, 8, 0))
            identities = {p.name: json.loads(p.read_text())["device_id"]
                          for p in (Path(base) / "devices").glob("*.json")}
            rows = [json.loads(line) for line in (Path(base) / "run/results.jsonl").read_text().splitlines()]
            self.assertEqual(sorted(x["task_id"] for x in rows), list(range(80)))
            owner_connections = {}
            for row in rows:
                owner_connections.setdefault(row["worker_id"], set()).add(row["connection_id"])
            self.assertTrue(all(len(value) == 1 for value in owner_connections.values()))
            self.assertEqual(len(set.union(*owner_connections.values())), len(owner_connections))
            self.assertFalse(any(thread.is_alive() for thread in first.worker_threads))
            second = self.run_engine(base, remote, "second")
            b = second.snapshot()
            self.assertEqual((b["registered"], b["reused"], b["completed"]), (0, 8, 80))
            self.assertEqual(identities, {p.name: json.loads(p.read_text())["device_id"]
                                         for p in (Path(base) / "devices").glob("*.json")})
            self.assertEqual(sum(json.loads(p.read_text())["uses"]
                                 for p in (Path(base) / "devices").glob("*.json")), 160)

    def test_503_is_an_error_not_a_hidden_retry(self):
        with tempfile.TemporaryDirectory() as base, MockServer(.001, fail_every=5) as remote:
            value = self.run_engine(base, remote, workers=4, tasks=20).snapshot()
            self.assertEqual((value["completed"], value["ok"], value["failed"]), (20, 16, 4))
            self.assertEqual(value["statuses"]["http_503"], 4)
            self.assertEqual(value["retries"], 0)

    def test_cancellation_closes_workers_and_releases_device_files(self):
        with tempfile.TemporaryDirectory() as base, MockServer(.1) as remote:
            engine = Engine(Config(8, 100000, 4, 2), Path(base) / "devices",
                            Path(base) / "run",
                            lambda owner: LoopbackBackend(remote.endpoint, owner, 2)).start()
            deadline = time.monotonic() + 5
            while engine.snapshot()["completed"] < 8 and time.monotonic() < deadline:
                engine.wait(.02)
            engine.stop()
            self.assertTrue(engine.wait(5))
            self.assertEqual(engine.snapshot()["phase"], "stopped")
            self.assertFalse(any(thread.is_alive() for thread in engine.worker_threads))
            with DeviceFile(Path(base) / "devices", 0):
                pass

    def test_device_file_cannot_have_two_owners(self):
        with tempfile.TemporaryDirectory() as base:
            with DeviceFile(base, 0):
                with self.assertRaises(DeviceOwnedElsewhere):
                    with DeviceFile(base, 0):
                        pass

    def test_rejects_third_party_endpoint_and_invalid_limits(self):
        with self.assertRaises(ValueError):
            LoopbackBackend("https://example.com", 0)
        with self.assertRaises(ValueError):
            Config(workers=0)


if __name__ == "__main__":
    unittest.main()
