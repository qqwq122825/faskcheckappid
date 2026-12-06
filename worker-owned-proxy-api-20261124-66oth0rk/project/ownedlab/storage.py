"""One device file and one lifetime lease per worker, never per task."""
import fcntl
import json
import os
from pathlib import Path
import tempfile


class DeviceOwnedElsewhere(RuntimeError):
    pass


class DeviceFile:
    def __init__(self, directory, owner):
        self.directory = Path(directory)
        self.owner = owner
        self.path = self.directory / f"worker-{owner:04d}.json"
        self.handle = None

    def __enter__(self):
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.handle = self.path.with_suffix(".lease").open("a+")
        os.chmod(self.path.with_suffix(".lease"), 0o600)
        try:
            fcntl.flock(self.handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.handle.close()
            raise DeviceOwnedElsewhere("Device already has a lifetime owner") from None
        return self

    def load(self):
        if not self.path.exists():
            return None
        value = json.loads(self.path.read_text())
        if (value.get("schema") != 1 or value.get("owner") != self.owner
                or not isinstance(value.get("device_id"), str)
                or not isinstance(value.get("uses"), int) or value["uses"] < 0):
            raise ValueError("Unrecognized device format; no legacy migration is implicit")
        return value

    def save(self, value):
        raw = (json.dumps(value, sort_keys=True) + "\n").encode()
        fd, temporary = tempfile.mkstemp(dir=self.directory, prefix=".device-")
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(raw)
                output.flush()
                os.fsync(output.fileno())
            os.chmod(temporary, 0o600)
            os.replace(temporary, self.path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)

    def __exit__(self, *exc):
        fcntl.flock(self.handle, fcntl.LOCK_UN)
        self.handle.close()

