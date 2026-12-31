"""Exercise one loopback listener with a paused handshake and a normal client."""
import asyncio
import os
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from aioquic.asyncio import connect, QuicConnectionProtocol
from aioquic.h3.connection import H3Connection
from aioquic.h3.events import DataReceived, HeadersReceived
from aioquic.quic.events import StreamReset
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import QuicConnection

HOST = "127.0.0.1"


class Client(QuicConnectionProtocol):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.http = H3Connection(self._quic)
        self.results = {}
        self.bodies = {}
        self.cancel = set()
        self.on_first = {}

    def quic_event_received(self, event):
        if isinstance(event, StreamReset):
            if not self.results[event.stream_id].done():
                self.results[event.stream_id].set_result(None)
        for item in self.http.handle_event(event):
            if isinstance(item, HeadersReceived) and item.stream_ended:
                self.results[item.stream_id].set_result(dict(item.headers)[b":status"])
            if isinstance(item, DataReceived) and not self.results[item.stream_id].done():
                body = self.bodies[item.stream_id]
                body.extend(item.data)
                callback = self.on_first.pop(item.stream_id, None)
                if callback:
                    callback()
                if item.stream_id in self.cancel:
                    self._quic.stop_stream(item.stream_id, 0x10c)
                    self.transmit()
                    self.results[item.stream_id].set_result(bytes(body))
                elif item.stream_ended:
                    self.results[item.stream_id].set_result(bytes(body))

    async def get(self, path, cancel=False, on_first=None):
        sid = self._quic.get_next_available_stream_id()
        self.bodies[sid] = bytearray()
        if on_first:
            self.on_first[sid] = on_first
        if cancel:
            self.cancel.add(sid)
        result = self.results[sid] = asyncio.get_running_loop().create_future()
        self.http.send_headers(sid, [(b":method", b"GET"), (b":scheme", b"https"),
                                     (b":authority", b"localhost"), (b":path", path)], end_stream=True)
        self.transmit()
        return await asyncio.wait_for(result, 2)


def config():
    return QuicConfiguration(is_client=True, alpn_protocols=["h3"], verify_mode=ssl.CERT_NONE)


async def check(cert, key, budget, slots=128, drain=False):
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        port = probe.getsockname()[1]
    proc = await asyncio.create_subprocess_exec(
        sys.argv[1], str(port), str(cert), str(key), str(budget), str(slots * 65536),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)

    async def stats(cmd=b"stats"):
        proc.stdin.write(cmd + b"\n")
        row = await asyncio.wait_for(proc.stdout.readline(), 2)
        assert row, "listener exited"
        fields = "active pending memory completed timeout pendingReject ipReject memoryReject handles"
        return dict(zip(fields.split(), map(int, row.split()), strict=True))

    async def wait_for(predicate):
        for _ in range(150):
            state = await stats()
            if predicate(state):
                return state
            await asyncio.sleep(.01)
        raise AssertionError(state)

    def paused_handshake():
        conn = QuicConnection(configuration=config())
        now = time.monotonic()
        conn.connect((HOST, port), now)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            for data, addr in conn.datagrams_to_send(now):
                sock.sendto(data, addr)
                break  # Exactly one Initial datagram per attempt.

    def empty(s):
        return not (s["active"] or s["pending"] or s["memory"] or s["handles"])

    try:
        assert await asyncio.wait_for(proc.stdout.readline(), 4)
        if slots <= 5:
            async with connect(HOST, port, configuration=config(), create_protocol=Client) as client:
                assert await client.get(b"/file") == data
                await wait_for(lambda s: not s["handles"])
                if slots == 5:
                    # Two streams must compete for five slots without stalling.
                    assert await asyncio.gather(client.get(b"/file"), client.get(b"/file")) == [data, data]
                    await wait_for(lambda s: not s["handles"])
                else:
                    # Stop the pool before the first ACK unlocks the sole slot.
                    assert await client.get(b"/file", on_first=lambda: proc.stdin.write(b"reject\n")) is None
                    assert await proc.stdout.readline()
                    await wait_for(lambda s: not s["handles"])
                    assert await client.get(b"/file") == b"503"
            await wait_for(empty)
            return
        paused_handshake()
        if budget == 1:
            await wait_for(lambda s: s["memoryReject"] and empty(s))
            return
        await wait_for(lambda s: s["pending"] == 1 and 0 < s["memory"] <= budget)
        paused_handshake()
        await wait_for(lambda s: s["pendingReject"] == 1 and s["active"] == 1)
        await wait_for(lambda s: s["timeout"] == 1 and empty(s))
        async with connect(HOST, port, configuration=config(), create_protocol=Client) as client:
            await client.ping()
            await wait_for(lambda s: s["completed"] == 1 and not s["pending"])
            paused_handshake()
            await wait_for(lambda s: s["ipReject"] == 1 and s["active"] == 1)
            assert await client.get(b"/large") is None
            await wait_for(lambda s: s["memoryReject"] and s["memory"] <= budget)
            assert await client.get(b"/missing-file") == b"500"
            partial = await client.get(b"/file", cancel=True)
            assert 0 < len(partial) < len(data) and data.startswith(partial)
            await wait_for(lambda s: not s["handles"])
            results = await asyncio.gather(client.get(b"/file"), client.get(b"/file"))
            assert results == [data, data]
            await wait_for(lambda s: not s["handles"])
            # At most four blocks may reach the client before its first ACK.
            # Force a short read after headers, then verify reuse of the connection.
            source = Path(str(cert) + ".data")
            assert await client.get(b"/file", on_first=lambda: source.write_bytes(b"")) is None
            assert source.stat().st_size == 0
            await wait_for(lambda s: not s["handles"])
            source.write_bytes(data)
            assert await client.get(b"/file") == data
            await wait_for(lambda s: not s["handles"])
            if drain:
                # Stop after the first DATA frame while later windows still need BlockingIo.
                received = await client.get(b"/file", on_first=lambda: proc.stdin.write(b"stop\n"))
                assert received == data, f"drain received {None if received is None else len(received)} of {len(data)}"
                await asyncio.wait_for(proc.wait(), 4)
                assert proc.returncode == 0
                return
            await stats(b"reject")
            assert await client.get(b"/file") == b"503"
            assert not (await stats())["handles"]
            assert await client.get(b"/ok") == b"ok"
        await wait_for(empty)
        before = (await stats())["completed"]
        env = dict(os.environ, SSL_CERT_FILE=str(cert))
        subprocess.run([sys.argv[1], f"https://{HOST}:{port}/ok", "trusted"],
                       env=env, check=True, timeout=4)
        await wait_for(empty)
        assert (await stats())["completed"] == before + 1, "expected one handshake for nine requests"
        subprocess.run([sys.argv[1], f"https://{HOST}:{port}/ok", "untrusted"],
                       check=True, timeout=4)
    finally:
        if proc.returncode is None:
            proc.stdin.write(b"stop\n")
            try:
                await asyncio.wait_for(proc.wait(), 4)
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
                raise
        assert proc.returncode == 0


with tempfile.TemporaryDirectory() as folder:
    cert, key = Path(folder) / "cert.pem", Path(folder) / "key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1", "-out", cert, "-keyout", key],
                   check=True, stderr=subprocess.DEVNULL)
    data = bytes(range(256)) * 2048 + b"end"
    Path(str(cert) + ".data").write_bytes(data)
    for budget in (1, 1024 * 1024):
        asyncio.run(asyncio.wait_for(check(cert, key, budget), 8))
    for slots in (1, 5):
        asyncio.run(asyncio.wait_for(check(cert, key, 1024 * 1024, slots), 8))
    asyncio.run(asyncio.wait_for(check(cert, key, 1024 * 1024, drain=True), 8))
