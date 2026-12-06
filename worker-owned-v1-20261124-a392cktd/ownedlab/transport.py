"""Per-worker transport; the shipped implementation accepts loopback only.

No third-party account validation, proxy supplier, SOCKS implementation, or
legacy protocol bridge is included. Production protocols need a separate,
reviewed backend implementing this interface.
"""
import http.client
import json
import ssl
from typing import Protocol
from urllib.parse import urlsplit


class Backend(Protocol):
    def open(self): ...
    def register_device(self) -> str: ...
    def execute(self, task_id: int, device: dict) -> tuple[str, int]: ...
    def close(self): ...


class HTTPStatusError(RuntimeError):
    def __init__(self, status):
        self.status = status
        super().__init__(f"http_{status}")


class LoopbackBackend:
    def __init__(self, endpoint, owner, timeout=5):
        parsed = urlsplit(endpoint)
        if (parsed.scheme not in ("http", "https")
                or parsed.hostname not in ("127.0.0.1", "localhost", "::1")
                or parsed.username or parsed.password or parsed.query):
            raise ValueError("This lab backend only accepts a credential-free loopback endpoint")
        self.owner, self.parsed, self.timeout = owner, parsed, timeout
        self.connection = None

    def open(self):
        if self.parsed.scheme == "https":
            self.connection = http.client.HTTPSConnection(
                self.parsed.hostname, self.parsed.port, timeout=self.timeout,
                context=ssl.create_default_context())
        else:
            self.connection = http.client.HTTPConnection(
                self.parsed.hostname, self.parsed.port, timeout=self.timeout)
        self.connection.connect()

    def _call(self, path, payload):
        if self.connection is None:
            self.open()
        body = json.dumps(payload).encode()
        self.connection.request("POST", path, body,
                                {"Content-Type": "application/json"})
        response = self.connection.getresponse()
        raw = response.read(65537)
        if len(raw) > 65536:
            raise ValueError("Response too large")
        if response.status != 200:
            # No hidden retries, proxy rotation or automatic write replay.
            raise HTTPStatusError(response.status)
        return json.loads(raw)

    def register_device(self):
        value = self._call("/register", {"owner": self.owner})
        if not isinstance(value.get("device_id"), str):
            raise ValueError("Missing mock device identity")
        return value["device_id"]

    def execute(self, task_id, device):
        value = self._call("/work", {"owner": self.owner,
                                     "task_id": task_id,
                                     "device_id": device["device_id"]})
        if value.get("task_id") != task_id or value.get("owner") != self.owner:
            raise ValueError("Response ownership mismatch")
        return "demo_ok", int(value["connection_id"])

    def close(self):
        if self.connection is not None:
            self.connection.close()
            self.connection = None

