"""Build without sudo, then run built-in unittest TCP interoperability tests."""

from common import run_main, unittest_entry


def main():
    unittest_entry("tcp", "tcp-smoke", tools=("ethtool", "tc"), timeout=120, grace=10)


if __name__ == "__main__":
    run_main(main)
