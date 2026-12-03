from concurrent.futures import ThreadPoolExecutor
import json
import socket
import struct
import time

from common import command
from net_helpers import CLIENT, SERVER, MIB, ack_loss, impairment, impairment_stats, ping, serve_linux, transfer
from resources import TcpCase


class TcpEchoTests(TcpCase):
    def test_dynamic_arp_and_icmp(self):
        neighbors = json.loads(command("ip", "-j", "neigh", "show", "dev", "client0"))
        self.assertFalse(any(row["dst"] == SERVER for row in neighbors))
        ping()
        neighbors = json.loads(command("ip", "-j", "neigh", "show", "dev", "client0"))
        self.assertTrue(any(row["dst"] == SERVER and row.get("lladdr") == "02:00:00:00:00:02"
                            for row in neighbors))
        self.capture.wait_for(lambda: self.capture.arp_requests > 0 and self.capture.arp_replies > 0,
                              "missing ARP capture evidence")

    def test_exact_echo(self):
        for size, chunks in ((128, 13), (1460, 1460), (MIB, 4096)):
            with self.subTest(size=size, chunks=chunks):
                payload = (bytes(range(256)) * ((size + 255) // 256))[:size]
                transfer(payload, chunks=chunks)
                self.capture.wait_for(lambda: self.capture.tcp_packets > 0, "missing TCP capture evidence")

    def test_sequential_connections(self):
        for index in range(100):
            transfer(f"connection-{index}:".encode() + bytes(range(128)), chunks=13)
        self.assertIn("accepted=100, closed=100,", self.echo_server.shutdown())

    def test_concurrent_clients(self):
        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(lambda index: transfer(bytes([index]) * 65536), range(8)))

    def test_paused_reader_flow_control(self):
        before = self.capture.zero_windows
        transfer(bytes(range(256)) * (MIB // 256), pause=True)
        self.capture.wait_for(lambda: self.capture.zero_windows > before,
                              "paused reader did not exercise a zero TCP window")

    def test_reset_and_reconnect(self):
        with socket.create_connection((SERVER, 8000), timeout=8) as peer:
            payload = b"before-reset"
            peer.sendall(payload)
            data = bytearray()
            while len(data) < len(payload):
                chunk = peer.recv(len(payload) - len(data))
                self.assertTrue(chunk, "EOF before reset")
                data.extend(chunk)
            self.assertEqual(data, payload)
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        transfer(b"after-reset")
        self.assertIn("resets=1,", self.echo_server.shutdown())

    def test_client_egress_delay(self):
        with impairment("delay"):
            started = time.monotonic()
            transfer(b"delayed-kernel-egress")
            elapsed = time.monotonic() - started
            stats = impairment_stats()
            self.assertGreater(stats["packets"], 0)
            self.assertGreaterEqual(elapsed, 0.04)

    def test_ack_loss_retransmission(self):
        ack_loss(self.capture)


class TcpClientTests(TcpCase):
    start_echo = False

    def test_active_open(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind((CLIENT, 8001))
            listener.listen(1)
            with ThreadPoolExecutor(max_workers=1) as executor:
                peer = executor.submit(serve_linux, listener)
                process = self.network.spawn("client", self.network.server, self.binary, "server0", "connect")
                output = process.wait(timeout=20)
                self.assertIn("PASS: active TCP open and exact 1048576-byte echo", output)
                self.assertIn("Packet accounting:", output)
                peer.result(timeout=12)

    def test_connection_timeout(self):
        with impairment("tcp"):
            process = self.network.spawn("client", self.network.server, self.binary, "server0", "timeout")
            output = process.wait(timeout=10)
            self.assertIn("PASS: TCP connection timed out without TCP replies", output)
            self.assertIn("Packet accounting:", output)
            self.assertGreater(impairment_stats()["drops"], 0)
