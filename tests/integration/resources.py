from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

from common import command, require, stop
from net_helpers import CLIENT, SERVER, Capture


class Process:
    def __init__(self, path, args, managed):
        self.path = path
        self.managed = managed
        self.output = None
        with path.open("w") as log:
            self.process = subprocess.Popen(
                args, stdout=log, stderr=subprocess.STDOUT,
                stdin=subprocess.PIPE if managed else subprocess.DEVNULL,
            )

    def log(self):
        with self.path.open("rb") as log:
            log.seek(max(0, self.path.stat().st_size - 12000))
            return log.read().decode(errors="replace")

    def ready(self):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            require(self.process.poll() is None, f"process exited before readiness:\n{self.log()}")
            if "READY:" in self.log():
                return
            time.sleep(0.02)
        raise RuntimeError(f"readiness timeout:\n{self.log()}")

    def wait(self, timeout=12):
        status = self.process.wait(timeout=timeout)
        if self.output is None:
            self.output = self.log()
            print(self.output, end="")
        require(status == 0, f"test subprocess exited with status {status}:\n{self.output}")
        return self.output

    def shutdown(self):
        if self.output is None:
            require(self.managed, "only managed echo servers accept shutdown")
            require(self.process.poll() is None, f"server exited before shutdown:\n{self.log()}")
            self.process.stdin.write(b"stop\n")
            self.process.stdin.close()
            output = self.wait(timeout=5)
            require("Packet accounting:" in output, "server did not verify final packet ownership")
        return self.output


class Network:
    def __init__(self, directory):
        self.directory = directory
        self.namespaces = []
        self.children = []
        self.original = None
        self.suffix = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"

    def namespace(self, prefix):
        name = f"xdp-{prefix}-{self.suffix}"
        command("ip", "netns", "add", name)
        self.namespaces.append(name)
        return name

    def spawn(self, name, namespace, *args, managed=False):
        process = Process(
            self.directory / f"{name}.log",
            ["ip", "netns", "exec", namespace, *map(str, args)],
            managed,
        )
        self.children.append(process)
        return process

    def enter(self, namespace):
        require(hasattr(os, "setns"), "TCP tests require Python 3.12+ with os.setns")
        self.original = os.open("/proc/self/ns/net", os.O_RDONLY)
        with open(f"/var/run/netns/{namespace}", "rb") as target:
            os.setns(target.fileno(), os.CLONE_NEWNET)

    def cleanup(self):
        errors = []
        for child in self.children:
            try:
                stop(child.process)
            except (OSError, subprocess.SubprocessError) as error:
                errors.append(f"process {child.process.pid}: {error}")
            if child.process.returncode:
                print(child.log(), file=sys.stderr)
        if self.original is not None:
            try:
                os.setns(self.original, os.CLONE_NEWNET)
            except OSError as error:
                errors.append(f"restore network namespace: {error}")
            finally:
                os.close(self.original)
        for namespace in reversed(self.namespaces):
            try:
                command("ip", "netns", "delete", namespace)
            except (OSError, subprocess.SubprocessError) as error:
                errors.append(f"{namespace}: {error}")
        require(not errors, f"test cleanup failed: {errors}")


@contextmanager
def isolated(directory):
    require(os.geteuid() == 0, "use the unprivileged launcher; it elevates only integration tests")
    network = Network(directory)
    try:
        yield network
    finally:
        network.cleanup()


@contextmanager
def raw_network(directory):
    with isolated(directory) as network:
        network.raw = network.namespace("smoke")
        command("ip", "-n", network.raw, "link", "add", "xdp-tx",
                "type", "veth", "peer", "name", "xdp-rx")
        for interface, mac in (
            ("xdp-tx", "02:00:00:00:00:01"),
            ("xdp-rx", "02:00:00:00:00:02"),
        ):
            command("ip", "-n", network.raw, "link", "set", interface,
                    "addrgenmode", "none", "address", mac, "up")
        print(f"Testing AF_XDP in namespace {network.raw}", flush=True)
        yield network


@contextmanager
def tcp_network(directory):
    with isolated(directory) as network:
        network.client = network.namespace("tcp-client")
        network.server = network.namespace("tcp-server")
        command("ip", "-n", network.client, "link", "add", "client0", "type", "veth",
                "peer", "name", "server0", "netns", network.server)
        for namespace, interface, mac in (
            (network.client, "client0", "02:00:00:00:00:01"),
            (network.server, "server0", "02:00:00:00:00:02"),
        ):
            command("ip", "-n", namespace, "link", "set", interface,
                    "addrgenmode", "none", "address", mac, "up")
            command("ip", "netns", "exec", namespace, "ethtool", "-K", interface,
                    "tx", "off", "tso", "off", "gso", "off", "gro", "off")
            features = command("ip", "netns", "exec", namespace, "ethtool", "-k", interface)
            for feature in ("tx-checksumming", "tcp-segmentation-offload",
                            "generic-segmentation-offload", "generic-receive-offload"):
                require(f"{feature}: off" in features,
                        f"required offload remains enabled on {interface}: {feature}")
        command("ip", "-n", network.client, "address", "add", f"{CLIENT}/24", "dev", "client0")
        addresses = json.loads(command("ip", "-j", "-n", network.server, "address", "show"))
        require(not any(item.get("local") == SERVER for row in addresses
                        for item in row["addr_info"]), "server IP exists in the kernel")
        print("PASS: isolated veth offloads verified; server IP is userspace-only", flush=True)
        network.enter(network.client)
        yield network


class IntegrationCase(unittest.TestCase):
    def run(self, result=None):
        # unittest skips doCleanups on KeyboardInterrupt; ExitStack covers that path too.
        with ExitStack() as self.resources:
            self.addCleanup(self.resources.close)
            return super().run(result)

    def setUp(self):
        require(os.geteuid() == 0, "use the unprivileged integration-test launcher")
        binary = os.environ.get("RUST_XDP_TEST_BINARY")
        require(binary is not None, "run tests through scripts/test_tcp.py or scripts/test_xdp.py")
        self.binary = Path(binary).resolve(strict=True)
        self.directory = Path(self.resources.enter_context(tempfile.TemporaryDirectory(prefix="xdp-test-")))


class RawCase(IntegrationCase):
    def setUp(self):
        super().setUp()
        self.network = self.resources.enter_context(raw_network(self.directory))


class TcpCase(IntegrationCase):
    start_echo = True

    def setUp(self):
        super().setUp()
        self.network = self.resources.enter_context(tcp_network(self.directory))
        self.capture = self.resources.enter_context(Capture())
        if self.start_echo:
            self.echo_server = self.network.spawn(
                "server", self.network.server, self.binary, "server0", "serve", managed=True,
            )
            self.echo_server.ready()
            self.resources.callback(self.echo_server.shutdown)
