"""Packet capture and kernel-peer operations used by integration tests."""

from contextlib import contextmanager
import json
import os
import socket
import struct
import threading
import time

from common import command, require


SERVER = "192.0.2.2"
CLIENT = "192.0.2.1"
MIB = 1024 * 1024


def checksum(data):
    if len(data) % 2:
        data += b"\0"
    value = sum(struct.unpack(f"!{len(data) // 2}H", data))
    while value >> 16:
        value = (value & 0xFFFF) + (value >> 16)
    return (~value) & 0xFFFF


class Capture:
    """Validate actual Ethernet/IP/TCP bytes and count server retransmissions."""

    def __init__(self):
        self.socket = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * MIB)
        self.socket.bind(("client0", 0))
        self.socket.settimeout(0.1)
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.error = None
        self.arp_requests = 0
        self.arp_replies = 0
        self.tcp_packets = 0
        self.zero_windows = 0
        self.repeated = {}
        self.seen = set()
        self.thread = threading.Thread(target=self.run, name="packet-capture")

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, _kind, _value, _trace):
        self.stop_event.set()
        self.thread.join(timeout=2)
        require(not self.thread.is_alive(), "packet capture did not stop")
        # SOL_PACKET / PACKET_STATISTICS: packet and drop counts.
        _, drops = struct.unpack("II", self.socket.getsockopt(263, 6, 8))
        self.socket.close()
        require(drops == 0, f"capture lost {drops} packets; evidence is incomplete")
        if self.error is not None:
            raise self.error

    def retransmissions(self, port):
        with self.lock:
            return self.repeated.get(port, 0)

    def wait_for(self, predicate, message):
        deadline = time.monotonic() + 1
        while time.monotonic() < deadline:
            if self.error is not None:
                raise self.error
            if predicate():
                return
            self.stop_event.wait(0.01)
        raise RuntimeError(message)

    def run(self):
        try:
            while not self.stop_event.is_set():
                try:
                    frame = self.socket.recv(65536)
                except socket.timeout:
                    continue
                self.inspect(frame)
        except (OSError, RuntimeError, struct.error) as error:
            self.error = error
            self.stop_event.set()

    def inspect(self, frame):
        require(14 <= len(frame) <= 1514, f"invalid Ethernet frame size: {len(frame)}")
        if frame[12:14] == b"\x08\x06":
            require(len(frame) >= 42, "truncated ARP")
            opcode = struct.unpack("!H", frame[20:22])[0]
            self.arp_requests += opcode == 1
            self.arp_replies += opcode == 2
            return
        if frame[12:14] != b"\x08\x00":
            return
        packet = frame[14:]
        require(len(packet) >= 20, "truncated IPv4")
        ihl = (packet[0] & 15) * 4
        length = struct.unpack("!H", packet[2:4])[0]
        require(20 <= ihl <= length <= len(packet), "invalid IPv4 lengths")
        require(checksum(packet[:ihl]) == 0, "invalid IPv4 checksum")
        packet = packet[:length]
        if packet[9] != socket.IPPROTO_TCP:
            return
        tcp = packet[ihl:]
        require(len(tcp) >= 20, "truncated TCP")
        pseudo = packet[12:20] + bytes([0, socket.IPPROTO_TCP]) + struct.pack("!H", len(tcp))
        require(checksum(pseudo + tcp) == 0, "invalid TCP checksum (check veth offloads)")
        header = (tcp[12] >> 4) * 4
        require(20 <= header <= len(tcp), "invalid TCP header length")
        self.tcp_packets += 1
        if packet[12:16] == socket.inet_aton(CLIENT):
            self.zero_windows += tcp[14:16] == b"\0\0"
        payload_length = len(tcp) - header
        if packet[12:16] == socket.inet_aton(SERVER) and payload_length:
            _, port, sequence = struct.unpack("!HHI", tcp[:8])
            key = (port, sequence, payload_length)
            with self.lock:
                if key in self.seen:
                    self.repeated[port] = self.repeated.get(port, 0) + 1
                self.seen.add(key)


def ping():
    identifier = os.getpid() & 0xFFFF
    message = struct.pack("!BBHHH", 8, 0, 0, identifier, 1) + b"rust-xdp-icmp"
    message = message[:2] + struct.pack("!H", checksum(message)) + message[4:]
    with socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_ICMP) as peer:
        peer.settimeout(3)
        peer.sendto(message, (SERVER, 0))
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                packet, address = peer.recvfrom(2048)
            except socket.timeout as error:
                raise RuntimeError("no userspace ICMP reply before the three-second deadline") from error
            offset = (packet[0] & 15) * 4
            reply = packet[offset:]
            if address[0] == SERVER and reply[:2] == b"\0\0":
                require(checksum(reply) == 0, "invalid ICMP reply checksum")
                require(reply[4:] == message[4:], "incorrect ICMP echo")
                return
    raise RuntimeError("no userspace ICMP reply")


def transfer(payload, *, chunks=4096, pause=False):
    errors = []
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as peer:
        peer.settimeout(8)
        if pause:
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        peer.connect((SERVER, 8000))

        def send():
            try:
                for offset in range(0, len(payload), chunks):
                    peer.sendall(payload[offset:offset + chunks])
                peer.shutdown(socket.SHUT_WR)
            except OSError as error:
                errors.append(error)

        sender = threading.Thread(target=send, name="tcp-sender")
        sender.start()
        try:
            if pause:
                time.sleep(0.25)
            offset = 0
            while offset < len(payload):
                data = peer.recv(8192)
                require(data, f"premature EOF after {offset}/{len(payload)} bytes")
                require(data == payload[offset:offset + len(data)], f"echo corruption at {offset}")
                offset += len(data)
            require(peer.recv(1) == b"", "echo contained excess bytes")
        finally:
            peer.close()
            sender.join(timeout=9)
        require(not sender.is_alive(), "TCP sender did not stop")
        if errors:
            raise errors[0]


@contextmanager
def impairment(kind):
    created = False
    try:
        if kind == "delay":
            command("tc", "qdisc", "replace", "dev", "client0", "root",
                    "handle", "30:", "netem", "delay", "40ms")
            created = True
        else:
            command("tc", "qdisc", "replace", "dev", "client0", "root",
                    "handle", "1:", "prio", "bands", "3")
            created = True
            command("tc", "qdisc", "add", "dev", "client0", "parent", "1:3",
                    "handle", "30:", "netem", "loss", "100%")
            match = ["match", "ip", "protocol", "6", "0xff"]
            if kind == "acks":
                match += ["match", "u8", "0x10", "0xff", "at", "33"]
            command("tc", "filter", "add", "dev", "client0", "parent", "1:",
                    "protocol", "ip", "prio", "1", "u32", *match, "flowid", "1:3")
        yield
    finally:
        if created:
            command("tc", "qdisc", "del", "dev", "client0", "root")


def impairment_stats():
    rows = json.loads(command("tc", "-s", "-j", "qdisc", "show", "dev", "client0"))
    return next(row for row in rows if row["kind"] == "netem")


def ack_loss(capture):
    with socket.create_connection((SERVER, 8000), timeout=8) as peer:
        port = peer.getsockname()[1]
        time.sleep(0.05)
        before = capture.retransmissions(port)
        with impairment("acks"):
            payload = b"verify-smoltcp-retransmission" * 16
            peer.sendall(payload)
            received = bytearray()
            while len(received) < len(payload):
                data = peer.recv(len(payload) - len(received))
                require(data, "EOF during ACK-loss test")
                received.extend(data)
            require(received == payload, "corruption during ACK-loss test")
            deadline = time.monotonic() + 5
            while capture.retransmissions(port) == before and time.monotonic() < deadline:
                time.sleep(0.01)
            stats = impairment_stats()
            require(stats["drops"] > 0, f"ACK impairment dropped no packets: {stats}")
            require(capture.retransmissions(port) > before,
                    "no observed smoltcp payload retransmission while ACKs were dropped")
            print(f"dropped {stats['drops']} ACKs and observed smoltcp retransmission")
        peer.shutdown(socket.SHUT_WR)
        require(peer.recv(1) == b"", "duplicate data delivered after TCP recovery")


def serve_linux(listener):
    listener.settimeout(10)
    peer, _ = listener.accept()
    with peer:
        peer.settimeout(8)
        offset = 0
        while True:
            data = peer.recv(8192)
            if not data:
                break
            expected = bytes((((offset + index) * 31) & 255) ^ 0xA5 for index in range(len(data)))
            require(data == expected, f"active-open data corruption at {offset}")
            offset += len(data)
            require(offset <= MIB, "active client sent excess data")
            peer.sendall(data)
        require(offset == MIB, f"active client sent only {offset} bytes")
        peer.shutdown(socket.SHUT_WR)
