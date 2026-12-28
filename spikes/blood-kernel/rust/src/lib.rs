//! BKC1: the raw columnar file the spike kernels read. Layout in ../README.md.

pub const MAGIC: &[u8; 4] = b"BKC1";
pub const I64: u8 = 1;
pub const DATE: u8 = 2;
pub const F64: u8 = 3;
pub const STR: u8 = 4;
pub const CHAR1: u8 = 5;

/// A column's stored checksum covers its payload, its own header bytes and the row count.
pub fn column_checksum(payload: &[u8], header: &[u8], rows: u64) -> u64 {
    checksum(payload)
        .wrapping_add(checksum(header).wrapping_mul(3))
        .wrapping_add(checksum(&rows.to_le_bytes()).wrapping_mul(5))
}

/// Word-wise FNV-1a over the payload, tail zero padded, length mixed in last.
pub fn checksum(b: &[u8]) -> u64 {
    const P: u64 = 0x0000_0100_0000_01b3;
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut words = b.chunks_exact(8);
    for w in &mut words {
        h = (h ^ u64::from_le_bytes(w.try_into().unwrap())).wrapping_mul(P);
    }
    let tail = words.remainder();
    if !tail.is_empty() {
        let mut w = [0u8; 8];
        w[..tail.len()].copy_from_slice(tail);
        h = (h ^ u64::from_le_bytes(w)).wrapping_mul(P);
    }
    (h ^ b.len() as u64).wrapping_mul(P)
}
