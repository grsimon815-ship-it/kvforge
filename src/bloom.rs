//! Compact Bloom filter using Kirsch–Mitzenmacher double hashing.

use crate::crc::hash64;
use crate::error::{Error, Result};

/// Probabilistic set membership filter stored inside every SSTable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
    num_hashes: u32,
    num_bits: u32,
    bits: Vec<u8>,
}

impl BloomFilter {
    /// Build a Bloom filter from `keys` with approximately `bits_per_key` bits per item.
    pub fn build(keys: &[Vec<u8>], bits_per_key: usize) -> Self {
        let bpk = bits_per_key.max(2);
        let min_bits = 64usize;
        let num_bits = (keys.len().saturating_mul(bpk))
            .max(min_bits)
            .min(u32::MAX as usize);
        // Optimal k ≈ (m / n) * ln(2), clamped to [1, 30].
        let k = ((bpk as f64) * std::f64::consts::LN_2).round() as u32;
        let num_hashes = k.clamp(1, 30);
        let byte_len = num_bits.div_ceil(8);
        let mut filter = Self {
            num_hashes,
            num_bits: (byte_len * 8) as u32,
            bits: vec![0u8; byte_len],
        };
        for key in keys {
            filter.insert(key);
        }
        filter
    }

    fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = self.hashes(key);
        let m = u64::from(self.num_bits);
        for i in 0..u64::from(self.num_hashes) {
            let bit = (h1.wrapping_add(i.wrapping_mul(h2)) % m) as usize;
            self.bits[bit / 8] |= 1 << (bit % 8);
        }
    }

    /// Return `false` if `key` is definitely absent; `true` if it may be present.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.num_bits == 0 || self.bits.is_empty() {
            return true;
        }
        let (h1, h2) = self.hashes(key);
        let m = u64::from(self.num_bits);
        for i in 0..u64::from(self.num_hashes) {
            let bit = (h1.wrapping_add(i.wrapping_mul(h2)) % m) as usize;
            if (self.bits[bit / 8] & (1 << (bit % 8))) == 0 {
                return false;
            }
        }
        true
    }

    fn hashes(&self, key: &[u8]) -> (u64, u64) {
        let h1 = hash64(key, 0xA24B_AED4_963E_E407);
        let h2 = hash64(key, 0x9FB2_1C65_1E98_DF25) | 1; // odd step covers all slots
        (h1, h2)
    }

    /// Serialize into `[num_hashes: u32][num_bits: u32][bit_bytes]`.
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(8 + self.bits.len());
        buf.extend_from_slice(&self.num_hashes.to_le_bytes());
        buf.extend_from_slice(&self.num_bits.to_le_bytes());
        buf.extend_from_slice(&self.bits);
        buf
    }

    /// Decode a Bloom filter produced by [`Self::encode`].
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 8 {
            return Err(Error::corruption("bloom block truncated"));
        }
        let num_hashes = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
        let num_bits = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
        let expected_bytes = (num_bits as usize).div_ceil(8);
        if bytes.len() != 8 + expected_bytes {
            return Err(Error::corruption(format!(
                "bloom bitset length mismatch: expected {expected_bytes}, got {}",
                bytes.len() - 8
            )));
        }
        Ok(Self {
            num_hashes,
            num_bits,
            bits: bytes[8..].to_vec(),
        })
    }

    pub fn num_bits(&self) -> u32 {
        self.num_bits
    }

    pub fn num_hashes(&self) -> u32 {
        self.num_hashes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_false_negatives_and_low_false_positives() {
        let keys: Vec<Vec<u8>> = (0..10_000u32)
            .map(|i| format!("key:{i:06}").into_bytes())
            .collect();
        let filter = BloomFilter::build(&keys, 10);
        for k in &keys {
            assert!(filter.may_contain(k), "false negative for {k:?}");
        }
        let mut fps = 0usize;
        for i in 10_000..20_000u32 {
            let probe = format!("key:{i:06}");
            if filter.may_contain(probe.as_bytes()) {
                fps += 1;
            }
        }
        let rate = fps as f64 / 10_000.0;
        assert!(rate < 0.02, "unexpectedly high FP rate: {rate:.4}");
    }

    #[test]
    fn roundtrip_encode_decode() {
        let keys = vec![b"alpha".to_vec(), b"beta".to_vec(), b"gamma".to_vec()];
        let filter = BloomFilter::build(&keys, 10);
        let decoded = BloomFilter::decode(&filter.encode()).unwrap();
        assert_eq!(filter, decoded);
        assert!(decoded.may_contain(b"beta"));
    }
}
