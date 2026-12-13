//! Fast non-cryptographic hashing for internal graph tables and section checksums.
//!
//! `FastMap` and `FastSet` use `FxHash` (multiply-XOR), keeping lookup overhead minimal on
//! dense integer keys (`NodeId`, `(NodeId, u8)`) without pulling in external crates.
//! Section checksums support hardware-accelerated CRC32C (SSE4.2 on `x86_64`, `ARMv8` CRC on
//! `aarch64`, and slice-by-8 Castagnoli fallback elsewhere) as well as legacy 64-bit FNV-1a.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};

/// Fast multiply-XOR hasher for internal integer-keyed maps.
#[derive(Debug, Default)]
pub struct FxHasher {
    state: u64,
}

const FX_K: u64 = 0x517c_c1b7_2722_0a95;

impl FxHasher {
    #[inline]
    fn add(&mut self, word: u64) {
        self.state = (self.state.rotate_left(5) ^ word).wrapping_mul(FX_K);
    }
}

impl Hasher for FxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.state ^ (self.state >> 32)
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while let Some((chunk, rest)) = bytes.split_first_chunk::<8>() {
            self.add(u64::from_ne_bytes(*chunk));
            bytes = rest;
        }
        if let Some((chunk, rest)) = bytes.split_first_chunk::<4>() {
            self.add(u64::from(u32::from_ne_bytes(*chunk)));
            bytes = rest;
        }
        for &b in bytes {
            self.add(u64::from(b));
        }
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.add(u64::from(i));
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.add(u64::from(i));
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.add(i);
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.add(i as u64);
    }
}

pub type FastHasher = BuildHasherDefault<FxHasher>;
pub type FastMap<K, V> = HashMap<K, V, FastHasher>;
pub type FastSet<K> = HashSet<K, FastHasher>;

/// Initial FNV-1a-64 offset basis.
pub const FNV1A_64_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// Update a running 64-bit FNV-1a state with `bytes`.
#[must_use]
#[inline]
pub fn fnv1a_64_update(mut state: u64, bytes: &[u8]) -> u64 {
    const PRIME: u64 = 0x0100_0000_01b3;
    for &b in bytes {
        state ^= u64::from(b);
        state = state.wrapping_mul(PRIME);
    }
    state
}

/// 64-bit FNV-1a checksum used for key hashing and optional snapshot section integrity.
#[must_use]
#[inline]
pub fn fnv1a_64(bytes: &[u8]) -> u64 {
    fnv1a_64_update(FNV1A_64_OFFSET, bytes)
}

/// Reversed Castagnoli CRC32C polynomial (`0x1EDC6F41` bit-reversed).
const CRC32C_POLY: u32 = 0x82f6_3b78;

/// Precomputed slice-by-8 lookup tables for software CRC32C.
const CRC32C_TABLES: [[u32; 256]; 8] = {
    let mut t = [[0u32; 256]; 8];
    let mut i = 0u32;
    while i < 256 {
        let mut crc = i;
        let mut bit = 0;
        while bit < 8 {
            crc = if (crc & 1) != 0 { (crc >> 1) ^ CRC32C_POLY } else { crc >> 1 };
            bit += 1;
        }
        t[0][i as usize] = crc;
        i += 1;
    }
    let mut k = 1usize;
    while k < 8 {
        let mut j = 0usize;
        while j < 256 {
            let prev = t[k - 1][j];
            t[k][j] = (prev >> 8) ^ t[0][(prev & 0xff) as usize];
            j += 1;
        }
        k += 1;
    }
    t
};

/// Pure-Rust slice-by-8 CRC32C (Castagnoli) streaming update.
#[must_use]
pub fn crc32c_software_update(initial_crc: u32, bytes: &[u8]) -> u32 {
    let mut crc = !initial_crc;
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let lo = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ crc;
        let hi = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        crc = CRC32C_TABLES[7][(lo & 0xff) as usize]
            ^ CRC32C_TABLES[6][((lo >> 8) & 0xff) as usize]
            ^ CRC32C_TABLES[5][((lo >> 16) & 0xff) as usize]
            ^ CRC32C_TABLES[4][(lo >> 24) as usize]
            ^ CRC32C_TABLES[3][(hi & 0xff) as usize]
            ^ CRC32C_TABLES[2][((hi >> 8) & 0xff) as usize]
            ^ CRC32C_TABLES[1][((hi >> 16) & 0xff) as usize]
            ^ CRC32C_TABLES[0][(hi >> 24) as usize];
    }
    for &b in remainder {
        crc = (crc >> 8) ^ CRC32C_TABLES[0][((crc ^ u32::from(b)) & 0xff) as usize];
    }
    !crc
}

/// Pure-Rust slice-by-8 CRC32C (Castagnoli) implementation.
#[must_use]
pub fn crc32c_software(bytes: &[u8]) -> u32 {
    crc32c_software_update(0, bytes)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
fn crc32c_sse42_update(initial_crc: u32, bytes: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};

    let mut crc = u64::from(!initial_crc);
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &chunk in chunks {
        let word = u64::from_le_bytes(chunk);
        crc = _mm_crc32_u64(crc, word);
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "SSE4.2 _mm_crc32_u64 accumulates the 32-bit CRC32C value in the low 32 bits"
    )]
    let mut crc32 = crc as u32;
    for &b in remainder {
        crc32 = _mm_crc32_u8(crc32, b);
    }
    !crc32
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "crc")]
fn crc32c_aarch64_update(initial_crc: u32, bytes: &[u8]) -> u32 {
    use std::arch::aarch64::{__crc32cb, __crc32cd};

    let mut crc = !initial_crc;
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for &chunk in chunks {
        let word = u64::from_le_bytes(chunk);
        crc = __crc32cd(crc, word);
    }
    for &b in remainder {
        crc = __crc32cb(crc, b);
    }
    !crc
}

/// Hardware-accelerated streaming CRC32C (Castagnoli) update.
#[must_use]
#[inline]
pub fn crc32c_update(initial_crc: u32, bytes: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("sse4.2") {
            // SAFETY: SSE4.2 support was just verified at runtime.
            return unsafe { crc32c_sse42_update(initial_crc, bytes) };
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if std::arch::is_aarch64_feature_detected!("crc") {
            // SAFETY: ARMv8 CRC support was just verified at runtime.
            return unsafe { crc32c_aarch64_update(initial_crc, bytes) };
        }
    }
    crc32c_software_update(initial_crc, bytes)
}

/// Hardware-accelerated CRC32C (Castagnoli) checksum.
///
/// Uses SSE4.2 (`_mm_crc32_u64` / `_mm_crc32_u8`) when detected at runtime on `x86_64`,
/// or `ARMv8` CRC32C (`__crc32cd` / `__crc32cb`) when detected at runtime on `aarch64`,
/// falling back to a pure-Rust slice-by-8 implementation on other CPUs and `wasm32`.
#[must_use]
#[inline]
pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_update(0, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_matches_rfc3720_test_vectors() {
        assert_eq!(crc32c(b""), 0x0000_0000);
        assert_eq!(crc32c_software(b""), 0x0000_0000);
        // RFC 3720 standard check value for "123456789".
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        assert_eq!(crc32c_software(b"123456789"), 0xe306_9283);

        // RFC 3720 Appendix B.4 test vectors:
        // 32 bytes of zeros -> 0x8a9136aa
        assert_eq!(crc32c(&[0u8; 32]), 0x8a91_36aa);
        assert_eq!(crc32c_software(&[0u8; 32]), 0x8a91_36aa);
        // 32 bytes of 0xff -> 0x62a8ab43
        assert_eq!(crc32c(&[0xffu8; 32]), 0x62a8_ab43);
        assert_eq!(crc32c_software(&[0xffu8; 32]), 0x62a8_ab43);
        // 32 bytes of 0x00..0x1f -> 0x46dd794e
        let ascending: Vec<u8> = (0u8..32).collect();
        assert_eq!(crc32c(&ascending), 0x46dd_794e);
        assert_eq!(crc32c_software(&ascending), 0x46dd_794e);
        // 32 bytes of 0x1f..0x00 -> 0x113fdb5c
        let descending: Vec<u8> = (0u8..32).rev().collect();
        assert_eq!(crc32c(&descending), 0x113f_db5c);
        assert_eq!(crc32c_software(&descending), 0x113f_db5c);
    }

    #[test]
    fn crc32c_hardware_matches_software_across_lengths() {
        let mut buf = vec![0u8; 4096];
        let mut state = 0xdead_beef_cafe_babeu64;
        for b in &mut buf {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            *b = (state >> 56) as u8;
        }
        // Test every length 0..256 plus strided lengths up to 4096 and unaligned slice offsets.
        for len in 0..=256 {
            let slice = &buf[..len];
            assert_eq!(crc32c(slice), crc32c_software(slice), "mismatch at len={len}");
        }
        for len in (257..=4096).step_by(17) {
            let slice = &buf[..len];
            assert_eq!(crc32c(slice), crc32c_software(slice), "mismatch at len={len}");
        }
        for offset in 1..16 {
            let slice = &buf[offset..offset + 1025];
            assert_eq!(crc32c(slice), crc32c_software(slice), "mismatch at offset={offset}");
        }
    }

    #[test]
    fn streaming_updates_match_one_shot_hashes() {
        let data: Vec<u8> = (0usize..1027).map(|i| u8::try_from((i * 73 + 19) & 0xFF).unwrap()).collect();
        let full_crc = crc32c(&data);
        let full_fnv = fnv1a_64(&data);
        for split in [0, 1, 7, 8, 9, 63, 64, 513, data.len()] {
            let c1 = crc32c_update(0, &data[..split]);
            let c2 = crc32c_update(c1, &data[split..]);
            assert_eq!(c2, full_crc, "crc32c split={split}");
            let cs1 = crc32c_software_update(0, &data[..split]);
            let cs2 = crc32c_software_update(cs1, &data[split..]);
            assert_eq!(cs2, full_crc, "crc32c_software split={split}");
            let f1 = fnv1a_64_update(FNV1A_64_OFFSET, &data[..split]);
            let f2 = fnv1a_64_update(f1, &data[split..]);
            assert_eq!(f2, full_fnv, "fnv1a_64 split={split}");
        }
    }

    #[test]
    fn crc32c_update_matches_software_empty_unaligned_large_and_chunked() {
        // Empty input with zero and non-zero seeds.
        for seed in [0u32, 1, 0x1234_5678, 0xffff_ffff] {
            assert_eq!(
                crc32c_update(seed, &[]),
                crc32c_software_update(seed, &[]),
                "empty mismatch for seed={seed:#x}"
            );
        }

        // Unaligned offsets 0..8 and lengths 1..=129 with zero and non-zero seeds.
        let mut small = vec![0u8; 144];
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        for b in &mut small {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            *b = (rng >> 56) as u8;
        }
        for offset in 0..8 {
            for len in 1..=129 {
                let slice = &small[offset..offset + len];
                assert_eq!(
                    crc32c_update(0, slice),
                    crc32c_software_update(0, slice),
                    "mismatch at offset={offset}, len={len}"
                );
                let seed = 0xa5a5_5a5a ^ (u32::try_from(offset).unwrap() << 16) ^ u32::try_from(len).unwrap();
                assert_eq!(
                    crc32c_update(seed, slice),
                    crc32c_software_update(seed, slice),
                    "seeded mismatch at offset={offset}, len={len}"
                );
            }
        }

        // Multi-megabyte buffer (2 MiB + 13 bytes) with one-shot, unaligned, and chunked streaming.
        let large_len = 2 * 1024 * 1024 + 13;
        let mut large = vec![0u8; large_len];
        for (i, b) in large.iter_mut().enumerate() {
            *b = u8::try_from((i.wrapping_mul(131) ^ (i >> 7) ^ 0x5d) & 0xff).unwrap();
        }
        let expected_large = crc32c_software_update(0, &large);
        assert_eq!(crc32c_update(0, &large), expected_large);
        assert_eq!(crc32c_update(0, &large[3..]), crc32c_software_update(0, &large[3..]));

        // Chunked streaming with varying unaligned chunk sizes across the entire 2 MiB + 13 buffer.
        let chunk_sizes = [1usize, 3, 7, 8, 9, 15, 31, 64, 129, 4099, 65_537, 262_151];
        let mut pos = 0usize;
        let mut idx = 0usize;
        let mut hw_crc = 0u32;
        let mut sw_crc = 0u32;
        while pos < large.len() {
            let step = chunk_sizes[idx % chunk_sizes.len()].min(large.len() - pos);
            let chunk = &large[pos..pos + step];
            hw_crc = crc32c_update(hw_crc, chunk);
            sw_crc = crc32c_software_update(sw_crc, chunk);
            assert_eq!(hw_crc, sw_crc, "chunked mismatch at pos={pos}, step={step}");
            pos += step;
            idx += 1;
        }
        assert_eq!(hw_crc, expected_large);
    }

    #[test]
    fn fx_hasher_handles_all_tail_lengths() {
        let data: Vec<u8> = (1u8..=25).collect();
        let mut prev = None;
        for len in 0..=24 {
            let mut h1 = FxHasher::default();
            h1.write(&data[..len]);
            let mut h2 = FxHasher::default();
            h2.write(&data[..len]);
            let v = h1.finish();
            assert_eq!(v, h2.finish());
            if let Some(p) = prev
                && len > 0
            {
                assert_ne!(v, p, "expected distinct hashes at len={len}");
            }
            prev = Some(v);
        }
    }
}
