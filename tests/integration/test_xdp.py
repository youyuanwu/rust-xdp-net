from resources import RawCase


class RawPacketTests(RawCase):
    def check_packets(self, stress):
        flags = ["--stress"] if stress else []
        process = self.network.spawn(
            "packets", self.network.raw, self.binary, *flags, "xdp-tx", "xdp-rx",
        )
        output = process.wait(timeout=30 if stress else 15)
        self.assertIn("PASS: all expected frames verified", output)
        if stress:
            self.assertIn("10000 exact frames per direction", output)

    def test_single_frame(self):
        self.check_packets(False)

    def test_duplex_stress(self):
        self.check_packets(True)
