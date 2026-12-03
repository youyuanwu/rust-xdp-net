"""Build and process helpers shared by the isolated network test entry points."""

import argparse
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def build(package, tools=()):
    require(os.geteuid() != 0, "Run as your normal user; only the network tests need sudo.")
    for tool in ("cargo", "sudo", "ip", "timeout", *tools):
        require(shutil.which(tool) is not None, f"Missing required tool: {tool}")
    subprocess.run(
        ["cargo", "build", "--locked", "--jobs", "1",
         "--manifest-path", str(ROOT / "Cargo.toml"),
         "--target-dir", str(ROOT / "target"), "--package", package],
        check=True,
    )
    return ROOT / "target" / "debug" / package


def command(*args, timeout=10):
    return subprocess.run(
        args, check=True, text=True, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, timeout=timeout,
    ).stdout


def stop(process, grace=2):
    if process.poll() is not None:
        return
    try:
        os.kill(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        process.wait(timeout=2)
        return
    try:
        process.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        try:
            os.kill(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            process.wait(timeout=2)
            return
        process.wait(timeout=2)


def run_process(args, grace=2):
    process = subprocess.Popen(args)
    try:
        status = process.wait()
    finally:
        stop(process, grace=grace)
    if status:
        raise subprocess.CalledProcessError(status, args)


def run_elevated(script, binary, *, timeout, grace, args=()):
    run_process(
        ["sudo", "-A", "timeout", "--signal=TERM", f"--kill-after={grace}s",
         f"{timeout}s", sys.executable, "-B", str(script), "--binary", str(binary), *args],
        grace=grace + 2,
    )


def unittest_entry(suite, package, *, tools=(), timeout, grace):
    import unittest

    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--list", action="store_true")
    options, test_args = parser.parse_known_args()
    collection_only = options.list or any(arg in ("--help", "-h") for arg in test_args)
    if options.binary is None and not collection_only:
        require(os.geteuid() != 0, "Run as your normal user; only the network tests need sudo.")
        binary = build(package, tools=tools)
        run_elevated(Path(sys.argv[0]).resolve(), binary, timeout=timeout, grace=grace, args=test_args)
        return
    if options.binary is not None:
        require(os.geteuid() == 0, "internal test mode requires elevated privileges")
        os.environ["RUST_XDP_TEST_BINARY"] = str(options.binary.resolve(strict=True))

    class ListingRunner:
        def run(self, tests):
            def cases(group):
                for test in group:
                    if isinstance(test, unittest.TestSuite):
                        yield from cases(test)
                    else:
                        yield test
            for test in cases(tests):
                print(test.id())
            return unittest.TestResult()

    class Program(unittest.TestProgram):
        def runTests(self):
            require(self.test.countTestCases() > 0, "no integration tests matched the selection")
            super().runTests()

    def interrupt_tests(signum, _frame):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        raise KeyboardInterrupt(f"interrupted by signal {signum}")

    previous = {sig: signal.signal(sig, interrupt_tests) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        try:
            program = Program(
                module=None,
                argv=[sys.argv[0], "discover", "-s", str(ROOT / "tests" / "integration"),
                      "-p", f"test_{suite}.py", *test_args],
                exit=False, buffer=True,
                testRunner=ListingRunner() if options.list else None,
            )
        except KeyboardInterrupt as error:
            print(f"FAIL: {error}", file=sys.stderr)
            raise SystemExit(2) from error
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    count = program.test.countTestCases() if options.list else program.result.testsRun
    if options.list:
        print(f"{count} tests listed")
    else:
        raise SystemExit(0 if program.result.wasSuccessful() else 1)


class Interrupted(RuntimeError):
    def __init__(self, signum):
        super().__init__(f"interrupted by signal {signum}")
        self.signum = signum


def interrupted(signum, _frame):
    # A forwarded second signal must not interrupt namespace/process cleanup.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    raise Interrupted(signum)


def run_main(main):
    try:
        signal.signal(signal.SIGTERM, interrupted)
        signal.signal(signal.SIGINT, interrupted)
        main()
    except Interrupted as error:
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(128 + error.signum)
    except subprocess.CalledProcessError as error:
        print(f"FAIL: {error}", file=sys.stderr)
        if error.stdout:
            print(error.stdout, file=sys.stderr)
        if error.stderr:
            print(error.stderr, file=sys.stderr)
        sys.exit(error.returncode if error.returncode > 0 else 128 - error.returncode)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        sys.exit(1)
