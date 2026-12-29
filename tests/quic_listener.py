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
from aioquic.h3.events import DataReceived
from aioquic.quic.events import StreamReset
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import QuicConnection

HOST = "127.0.0.1"


class Client(QuicConnectionProtocol):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.http = H3Connection(self._quic)
        self.results = {}

    def quic_event_received(self, event):
        if isinstance(event, StreamReset):
            self.results[event.stream_id].set_result(None)
        for item in self.http.handle_event(event):
            if isinstance(item, DataReceived) and item.stream_ended:
                self.results[item.stream_id].set_result(item.data)

    async def get(self, path):
        sid = self._quic.get_next_available_stream_id()
        result = self.results[sid] = asyncio.get_running_loop().create_future()
        self.http.send_headers(sid, [(b":method", b"GET"), (b":scheme", b"https"),
                                     (b":authority", b"localhost"), (b":path", path)], end_stream=True)
        self.transmit()
        return await asyncio.wait_for(result, 2)


def config():
    return QuicConfiguration(is_client=True, alpn_protocols=["h3"], verify_mode=ssl.CERT_NONE)


async def check(cert, key, budget):
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        port = probe.getsockname()[1]
    proc = await asyncio.create_subprocess_exec(
        sys.argv[1], str(port), str(cert), str(key), str(budget),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)

    async def stats():
        proc.stdin.write(b"stats\n")
        row = await asyncio.wait_for(proc.stdout.readline(), 2)
        assert row, "listener exited"
        fields = "active pending memory completed timeout pendingReject ipReject memoryReject"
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
        return not (s["active"] or s["pending"] or s["memory"])

    try:
        assert await asyncio.wait_for(proc.stdout.readline(), 4)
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
            assert await client.get(b"/missing-file") is None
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
    for budget in (1, 1024 * 1024):
        asyncio.run(asyncio.wait_for(check(cert, key, budget), 8))
