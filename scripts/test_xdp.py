"""Build without sudo, then run built-in unittest raw AF_XDP tests."""

from common import run_main, unittest_entry


def main():
    unittest_entry("xdp", "xdp-smoke", timeout=60, grace=5)


if __name__ == "__main__":
    run_main(main)
