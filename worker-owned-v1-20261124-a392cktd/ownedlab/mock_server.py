"""An independent asyncio loopback test server, not part of executor CPU."""
import asyncio
import itertools
import json
import multiprocessing
import uuid


def _server_process(channel, latency, fail_every):
    async def serve():
        connections = itertools.count(1)

        async def connection(reader, writer):
            connection_id = next(connections)
            try:
                while True:
                    try:
                        head = await reader.readuntil(b"\r\n\r\n")
                    except (asyncio.IncompleteReadError, ConnectionError):
                        break
                    lines = head.decode("ascii").split("\r\n")
                    method, path, _version = lines[0].split()
                    headers = dict(line.split(":", 1) for line in lines[1:] if ":" in line)
                    length = int(headers.get("Content-Length", "0").strip())
                    if method != "POST" or length > 65536:
                        break
                    request = json.loads(await reader.readexactly(length))
                    owner = int(request["owner"])
                    status = 200
                    if path == "/register":
                        value = {"device_id": f"demo-{owner}-{uuid.uuid4().hex}"}
                    elif path == "/work":
                        task_id = int(request["task_id"])
                        if not request.get("device_id", "").startswith(f"demo-{owner}-"):
                            status, value = 400, {"error": "owner_mismatch"}
                        else:
                            await asyncio.sleep(latency)
                            status = 503 if fail_every and task_id % fail_every == 0 else 200
                            value = {"owner": owner, "task_id": task_id,
                                     "connection_id": connection_id}
                    else:
                        status, value = 404, {"error": "unknown_test_endpoint"}
                    raw = json.dumps(value).encode()
                    title = "OK" if status == 200 else "Test failure"
                    writer.write(f"HTTP/1.1 {status} {title}\r\nContent-Length: {len(raw)}\r\nContent-Type: application/json\r\nConnection: keep-alive\r\n\r\n".encode() + raw)
                    await writer.drain()
            except (ValueError, KeyError, OSError, asyncio.LimitOverrunError):
                pass
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass

        server = await asyncio.start_server(connection, "127.0.0.1", 0, backlog=2048)
        channel.send(server.sockets[0].getsockname()[1])
        channel.close()
        async with server:
            await server.serve_forever()

    asyncio.run(serve())


class MockServer:
    def __init__(self, latency=.25, fail_every=0):
        if not 0 <= latency <= 10 or fail_every < 0:
            raise ValueError("Invalid mock server parameters")
        self.latency, self.fail_every = latency, fail_every
        self.process = None

    def __enter__(self):
        context = multiprocessing.get_context("spawn")
        read, write = context.Pipe(duplex=False)
        self.process = context.Process(target=_server_process,
                                       args=(write, self.latency, self.fail_every))
        self.process.start()
        write.close()
        if not read.poll(15):
            self.__exit__()
            raise RuntimeError("Loopback mock server did not start")
        self.endpoint = f"http://127.0.0.1:{read.recv()}"
        read.close()
        return self

    def __exit__(self, *exc):
        if self.process is not None:
            if self.process.is_alive():
                self.process.terminate()
            self.process.join(5)
            self.process.close()
