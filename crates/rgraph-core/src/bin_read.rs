//! Bounds-checked little-endian binary readers built on `split_first_chunk`.

#[inline]
pub(crate) fn read_u16_le(bytes: &[u8], offset: usize) -> Option<u16> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<2>()?;
    Some(u16::from_le_bytes(chunk))
}

#[inline]
pub(crate) fn read_u32_le(bytes: &[u8], offset: usize) -> Option<u32> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<4>()?;
    Some(u32::from_le_bytes(chunk))
}

#[inline]
pub(crate) fn read_u64_le(bytes: &[u8], offset: usize) -> Option<u64> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<8>()?;
    Some(u64::from_le_bytes(chunk))
}

#[inline]
pub(crate) fn read_i64_le(bytes: &[u8], offset: usize) -> Option<i64> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<8>()?;
    Some(i64::from_le_bytes(chunk))
}

#[inline]
pub(crate) fn read_f32_le(bytes: &[u8], offset: usize) -> Option<f32> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<4>()?;
    Some(f32::from_le_bytes(chunk))
}

#[inline]
pub(crate) fn read_f64_le(bytes: &[u8], offset: usize) -> Option<f64> {
    let (&chunk, _) = bytes.get(offset..)?.split_first_chunk::<8>()?;
    Some(f64::from_le_bytes(chunk))
}
