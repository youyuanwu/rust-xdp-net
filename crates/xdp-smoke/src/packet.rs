use anyhow::{Result, ensure};
use xdp_net::MAX_PACKET_SIZE;

pub const SIZES: [usize; 4] = [60, 128, 512, MAX_PACKET_SIZE];
const MAGIC: &[u8; 8] = b"RUSTXDP1";
const HEADER_SIZE: usize = 48;

#[derive(Clone, Copy)]
pub struct Pattern {
    pub nonce: u128,
    pub phase: u8,
    pub direction: u8,
}

impl Pattern {
    pub fn write(self, sequence: usize, packet: &mut [u8; MAX_PACKET_SIZE]) -> usize {
        let length = SIZES[sequence % SIZES.len()];
        for (index, byte) in packet[..length].iter_mut().enumerate() {
            *byte = (index as u8).wrapping_mul(31).wrapping_add(sequence as u8) ^ self.nonce as u8;
        }
        packet[..6].copy_from_slice(&[2, 0, 0, 0, 0, 2 - self.direction]);
        packet[6..12].copy_from_slice(&[2, 0, 0, 0, 0, 1 + self.direction]);
        packet[12..14].copy_from_slice(&[0x88, 0xb5]);
        packet[14..22].copy_from_slice(MAGIC);
        packet[22..38].copy_from_slice(&self.nonce.to_be_bytes());
        packet[38] = self.phase;
        packet[39] = self.direction;
        packet[40..HEADER_SIZE].copy_from_slice(&(sequence as u64).to_be_bytes());
        length
    }
}

pub struct Verifier {
    pattern: Pattern,
    seen: Vec<bool>,
    received: usize,
    per_size: [usize; SIZES.len()],
    expected: [u8; MAX_PACKET_SIZE],
}

impl Verifier {
    pub fn new(pattern: Pattern, count: usize) -> Self {
        Self {
            pattern,
            seen: vec![false; count],
            received: 0,
            per_size: [0; SIZES.len()],
            expected: [0; MAX_PACKET_SIZE],
        }
    }

    pub fn record(&mut self, packet: &[u8]) -> Result<()> {
        if packet.len() < 14 || packet[12..14] != [0x88, 0xb5] {
            return Ok(());
        }
        ensure!(
            packet.len() >= HEADER_SIZE && &packet[14..22] == MAGIC,
            "truncated or malformed test frame"
        );
        if packet[22..38] != self.pattern.nonce.to_be_bytes() || packet[38] != self.pattern.phase {
            return Ok(());
        }
        ensure!(
            packet[39] == self.pattern.direction,
            "test frame arrived in the wrong direction"
        );
        let sequence = usize::try_from(u64::from_be_bytes(packet[40..HEADER_SIZE].try_into()?))?;
        ensure!(
            sequence < self.seen.len(),
            "out-of-range sequence {sequence}"
        );
        let length = self.pattern.write(sequence, &mut self.expected);
        ensure!(
            packet == &self.expected[..length],
            "frame bytes/length differ for sequence {sequence}"
        );
        ensure!(!self.seen[sequence], "duplicate frame {sequence}");
        self.seen[sequence] = true;
        self.received += 1;
        self.per_size[sequence % SIZES.len()] += 1;
        Ok(())
    }

    pub fn received(&self) -> usize {
        self.received
    }

    pub fn per_size(&self) -> [usize; SIZES.len()] {
        self.per_size
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATTERN: Pattern = Pattern {
        nonce: 42,
        phase: 2,
        direction: 0,
    };

    #[test]
    fn out_of_order_frames_are_verified_but_duplicates_fail() {
        let mut verifier = Verifier::new(PATTERN, 4);
        let mut packet = [0; MAX_PACKET_SIZE];
        for sequence in [3, 1, 0, 2] {
            let length = PATTERN.write(sequence, &mut packet);
            verifier.record(&packet[..length]).unwrap();
        }
        assert_eq!(verifier.received(), 4);
        assert!(verifier.record(&packet[..SIZES[2]]).is_err());
    }

    #[test]
    fn corruption_truncation_and_unexpected_sequences_fail_without_counting() {
        let mut verifier = Verifier::new(PATTERN, 4);
        let mut packet = [0; MAX_PACKET_SIZE];
        let length = PATTERN.write(3, &mut packet);
        packet[length - 1] ^= 1;
        assert!(verifier.record(&packet[..length]).is_err());
        let length = PATTERN.write(3, &mut packet);
        assert!(verifier.record(&packet[..length - 1]).is_err());
        let length = PATTERN.write(4, &mut packet);
        assert!(verifier.record(&packet[..length]).is_err());
        assert_eq!(verifier.received(), 0);
    }

    #[test]
    fn unrelated_traffic_is_not_counted_and_reflected_frames_fail() {
        let mut verifier = Verifier::new(PATTERN, 1);
        let mut packet = [0; MAX_PACKET_SIZE];
        let length = Pattern {
            nonce: 43,
            ..PATTERN
        }
        .write(0, &mut packet);
        verifier.record(&packet[..length]).unwrap();
        let length = Pattern {
            direction: 1,
            ..PATTERN
        }
        .write(0, &mut packet);
        assert!(verifier.record(&packet[..length]).is_err());
        verifier.record(&[0; 14]).unwrap();
        assert_eq!(verifier.received(), 0);
    }
}
