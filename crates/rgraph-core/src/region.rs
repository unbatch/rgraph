//! Immutable typed arrays backed by a heap `Vec<T>`, a shared `Arc<[u8]>` buffer, or a zero-copy
//! memory-mapped file (when the `mmap` feature is enabled).
//!
//! Large snapshot arrays (CSR offsets, adjacency lists, edge types, names, columnar attributes)
//! are never mutated after loading. `Region<T>` resolves its slice pointer once on construction
//! so dereferencing inside the hot search loop is a branchless `(ptr, len)` pair.

#[cfg(target_endian = "big")]
compile_error!("rgraph RGRAPH01 binary snapshots require a little-endian host");

use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

#[cfg(feature = "mmap")]
use memmap2::Mmap;

mod private {
    pub trait Sealed {}

    impl Sealed for u8 {}
    impl Sealed for u16 {}
    impl Sealed for u32 {}
    impl Sealed for u64 {}
    impl Sealed for i32 {}
    impl Sealed for i64 {}
    impl Sealed for f32 {}
    impl Sealed for f64 {}
}

/// Sealed plain-old-data marker: every bit pattern is valid, with no padding or drop glue.
///
/// Downstream crates cannot implement this trait:
///
/// ```compile_fail,E0277
/// #[derive(Clone, Copy)]
/// struct BadZst;
/// unsafe impl rgraph_core::region::Pod for BadZst {}
/// ```
///
/// # Safety
///
/// Implementors must have no padding bytes, no invalid bit patterns, no `Drop` glue,
/// and `std::mem::size_of::<Self>() > 0` (zero-sized types are forbidden).
pub unsafe trait Pod: private::Sealed + Copy + Send + Sync + 'static {}

// SAFETY: `u8` is a non-ZST primitive with no padding, all bit patterns valid, and no `Drop` glue.
unsafe impl Pod for u8 {}
// SAFETY: `u16` is a non-ZST primitive with no padding, all bit patterns valid, and no `Drop` glue.
unsafe impl Pod for u16 {}
// SAFETY: `u32` is a non-ZST primitive with no padding, all bit patterns valid, and no `Drop` glue.
unsafe impl Pod for u32 {}
// SAFETY: `u64` is a non-ZST primitive with no padding, all bit patterns valid, and no `Drop` glue.
unsafe impl Pod for u64 {}
// SAFETY: `i32` is a non-ZST primitive with no padding, all bit patterns valid, and no `Drop` glue.
unsafe impl Pod for i32 {}
// SAFETY: `i64` is a non-ZST primitive with no padding, all bit patterns valid, and no `Drop` glue.
unsafe impl Pod for i64 {}
// SAFETY: `f32` is a non-ZST primitive with no padding, all bit patterns valid, and no `Drop` glue.
unsafe impl Pod for f32 {}
// SAFETY: `f64` is a non-ZST primitive with no padding, all bit patterns valid, and no `Drop` glue.
unsafe impl Pod for f64 {}

enum Owner {
    /// Owned heap allocation stored as raw parts so moving `Region` never retags `ptr`.
    Heap { cap: usize },
    /// Shared immutable byte buffer (used for in-memory / WASM snapshots without `mmap`).
    Shared(Arc<[u8]>),
    /// Shared immutable `Vec<u8>` buffer transferring ownership without copying into `Arc<[u8]>`.
    SharedVec(Arc<Vec<u8>>),
    #[cfg(feature = "mmap")]
    Map(Arc<Mmap>),
}

/// An immutable `[T]` backed by an owned `Vec<T>`, a shared `Arc<[u8]>` buffer, or a memory-mapped file.
pub struct Region<T: Pod> {
    ptr: *const T,
    len: usize,
    owner: Owner,
}

impl<T: Pod> Drop for Region<T> {
    fn drop(&mut self) {
        if let Owner::Heap { cap } = self.owner {
            // SAFETY: `ptr`, `len`, and `cap` came from `Vec::into_raw_parts` in `From<Vec<T>>`.
            unsafe {
                drop(Vec::from_raw_parts(self.ptr.cast_mut(), self.len, cap));
            }
        }
    }
}

// SAFETY: `T: Pod` is `Send + Sync`, pointee is immutable for the lifetime of the region, and all owners are `Send + Sync`.
unsafe impl<T: Pod> Send for Region<T> {}
// SAFETY: `T: Pod` is `Send + Sync`, pointee is immutable for the lifetime of the region, and all owners are `Send + Sync`.
unsafe impl<T: Pod> Sync for Region<T> {}

impl<T: Pod> Default for Region<T> {
    fn default() -> Self {
        Self::from(Vec::new())
    }
}

impl<T: Pod> Clone for Region<T> {
    /// Clone this region: `O(1)` zero-copy `Arc::clone` for memory-mapped or shared-buffer regions,
    /// or a deep copy for heap-owned regions (zero allocation when empty).
    fn clone(&self) -> Self {
        match self.owner {
            #[cfg(feature = "mmap")]
            Owner::Map(ref map) => Self { ptr: self.ptr, len: self.len, owner: Owner::Map(Arc::clone(map)) },
            Owner::Shared(ref buf) => Self { ptr: self.ptr, len: self.len, owner: Owner::Shared(Arc::clone(buf)) },
            Owner::SharedVec(ref buf) => {
                Self { ptr: self.ptr, len: self.len, owner: Owner::SharedVec(Arc::clone(buf)) }
            }
            Owner::Heap { .. } => self.to_vec().into(),
        }
    }
}

impl Region<u8> {
    /// Wrap an entire shared byte buffer zero-copy as a `Region<u8>`.
    #[must_use]
    pub fn from_shared_bytes(buf: Arc<[u8]>) -> Self {
        let ptr = buf.as_ptr();
        let len = buf.len();
        Self { ptr, len, owner: Owner::Shared(buf) }
    }
}

impl<T: Pod> Region<T> {
    /// View `len` elements starting `offset` bytes into `map`.
    ///
    /// Rejects out-of-bounds ranges and misaligned offsets at load time.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if the range overflows, extends past EOF, or is misaligned for `T`.
    #[cfg(feature = "mmap")]
    pub fn mapped(map: Arc<Mmap>, offset: usize, len: usize) -> std::io::Result<Self> {
        let bad = |msg: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string());
        let bytes = len
            .checked_mul(std::mem::size_of::<T>())
            .ok_or_else(|| bad("snapshot section length overflows address space"))?;
        let end = offset.checked_add(bytes).ok_or_else(|| bad("snapshot section offset overflows"))?;
        if end > map.len() {
            return Err(bad("snapshot section extends past end of file"));
        }
        if len == 0 {
            return Ok(Self::default());
        }
        let start = map.as_ptr().wrapping_add(offset).cast::<T>();
        if !start.is_aligned() {
            return Err(bad("snapshot section is not aligned for element type"));
        }
        Ok(Self { ptr: start, len, owner: Owner::Map(map) })
    }

    /// View `len` elements starting `offset` bytes into a shared `Arc<Vec<u8>>` buffer without
    /// duplicating the underlying byte vector.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if the range overflows or extends past the buffer end.
    pub fn from_shared_vec(buf: Arc<Vec<u8>>, offset: usize, len: usize) -> std::io::Result<Self> {
        let bad = |msg: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string());
        let bytes = len
            .checked_mul(std::mem::size_of::<T>())
            .ok_or_else(|| bad("snapshot section length overflows address space"))?;
        let end = offset.checked_add(bytes).ok_or_else(|| bad("snapshot section offset overflows"))?;
        if end > buf.len() {
            return Err(bad("snapshot section extends past end of buffer"));
        }
        if len == 0 {
            return Ok(Self::default());
        }
        let start = buf.as_ptr().wrapping_add(offset);
        let typed_ptr = start.cast::<T>();
        if typed_ptr.is_aligned() {
            return Ok(Self { ptr: typed_ptr, len, owner: Owner::SharedVec(buf) });
        }
        let mut aligned: Vec<T> = Vec::with_capacity(len);
        // SAFETY: `offset..end` was bounds-checked against `buf.len()`, `aligned` has capacity for
        // `bytes` bytes (`len * size_of::<T>()`), and the source and newly allocated destination do not overlap.
        unsafe {
            std::ptr::copy_nonoverlapping(start, aligned.as_mut_ptr().cast::<u8>(), bytes);
        }
        // SAFETY: `copy_nonoverlapping` initialized all `len` elements and `T: Pod` allows any bit pattern.
        unsafe {
            aligned.set_len(len);
        }
        Ok(Self::from(aligned))
    }

    /// View `len` elements starting `offset` bytes into a shared `Arc<[u8]>` buffer.
    ///
    /// Uses a zero-copy slice when the buffer pointer at `offset` is naturally aligned for `T`,
    /// and transparently copies into an aligned `Vec<T>` if the caller's byte buffer is unaligned
    /// (for example, a 4-byte-aligned allocation on `wasm32` holding `u64` elements).
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if the range overflows or extends past the buffer end.
    pub fn from_shared_slice(buf: Arc<[u8]>, offset: usize, len: usize) -> std::io::Result<Self> {
        let bad = |msg: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string());
        let bytes = len
            .checked_mul(std::mem::size_of::<T>())
            .ok_or_else(|| bad("snapshot section length overflows address space"))?;
        let end = offset.checked_add(bytes).ok_or_else(|| bad("snapshot section offset overflows"))?;
        if end > buf.len() {
            return Err(bad("snapshot section extends past end of buffer"));
        }
        if len == 0 {
            return Ok(Self::default());
        }
        let start = buf.as_ptr().wrapping_add(offset);
        let typed_ptr = start.cast::<T>();
        if typed_ptr.is_aligned() {
            return Ok(Self { ptr: typed_ptr, len, owner: Owner::Shared(buf) });
        }
        // Fallback for unaligned byte buffers: copy bytes into a properly aligned Vec<T>.
        let mut aligned: Vec<T> = Vec::with_capacity(len);
        // SAFETY: `offset..end` was bounds-checked against `buf.len()`, `aligned` has capacity for
        // `bytes` bytes (`len * size_of::<T>()`), and the source and newly allocated destination do not overlap.
        unsafe {
            std::ptr::copy_nonoverlapping(start, aligned.as_mut_ptr().cast::<u8>(), bytes);
        }
        // SAFETY: `copy_nonoverlapping` initialized all `len` elements and `T: Pod` allows any bit pattern.
        unsafe {
            aligned.set_len(len);
        }
        Ok(Self::from(aligned))
    }

    /// Advise the OS kernel that this mapped region will be accessed randomly (cold sections
    /// such as display names or attribute blobs). No-op for heap/shared regions or non-Unix.
    pub fn advise_random(&self) {
        #[cfg(all(unix, feature = "mmap"))]
        if let Owner::Map(ref map) = self.owner {
            let bytes = self.len.saturating_mul(std::mem::size_of::<T>());
            if bytes > 0 {
                let offset = self.ptr.addr().saturating_sub(map.as_ptr().addr());
                let _ = map.advise_range(memmap2::Advice::Random, offset, bytes);
            }
        }
    }

    /// Advise the OS kernel that this mapped region will be read sequentially during warmup.
    pub fn advise_willneed(&self) {
        #[cfg(all(unix, feature = "mmap"))]
        if let Owner::Map(ref map) = self.owner {
            let bytes = self.len.saturating_mul(std::mem::size_of::<T>());
            if bytes > 0 {
                let offset = self.ptr.addr().saturating_sub(map.as_ptr().addr());
                let _ = map.advise_range(memmap2::Advice::WillNeed, offset, bytes);
            }
        }
    }

    /// Heap bytes owned exclusively by this region (`0` when backed by `mmap` or shared `Arc<[u8]>`).
    #[must_use]
    pub fn owned_bytes(&self) -> usize {
        match self.owner {
            Owner::Heap { cap } => cap * std::mem::size_of::<T>(),
            Owner::Shared(_) | Owner::SharedVec(_) => 0,
            #[cfg(feature = "mmap")]
            Owner::Map(_) => 0,
        }
    }

    /// Total byte size of the logical slice.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        self.len * std::mem::size_of::<T>()
    }

    #[must_use]
    pub fn is_mapped(&self) -> bool {
        #[cfg(feature = "mmap")]
        {
            matches!(self.owner, Owner::Map(_))
        }
        #[cfg(not(feature = "mmap"))]
        {
            false
        }
    }
}

impl<T: Pod> From<Vec<T>> for Region<T> {
    fn from(v: Vec<T>) -> Self {
        let mut v = std::mem::ManuallyDrop::new(v);
        let ptr = v.as_mut_ptr().cast_const();
        let len = v.len();
        let cap = v.capacity();
        Self { ptr, len, owner: Owner::Heap { cap } }
    }
}

impl<T: Pod> Deref for Region<T> {
    type Target = [T];

    #[inline]
    fn deref(&self) -> &[T] {
        // SAFETY: `ptr` and `len` were validated at construction and `owner` keeps the
        // backing memory alive and immutable for `&self`.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl<T: Pod> fmt::Debug for Region<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Region").field("len", &self.len).field("mapped", &self.is_mapped()).finish_non_exhaustive()
    }
}

fn prefault_bytes(bytes: &[u8]) -> u8 {
    if bytes.is_empty() {
        return 0;
    }
    let mut acc = 0u8;
    let mut i = 0;
    while i < bytes.len() {
        acc = acc.wrapping_add(bytes[i]);
        i += 4096;
    }
    acc = acc.wrapping_add(bytes[bytes.len() - 1]);
    std::hint::black_box(acc)
}

/// Touch one byte per 4 KiB page to fault hot CSR arrays sequentially into page cache.
/// Large regions (>= 64 MiB) are prefaulted in parallel chunks to saturate NVMe/memory bandwidth.
pub fn prefault<T: Pod>(data: &[T]) -> u8 {
    let byte_len = std::mem::size_of_val(data);
    if byte_len == 0 {
        return 0;
    }
    // SAFETY: `T: Pod` has no padding or uninitialized bytes.
    let bytes = unsafe { std::slice::from_raw_parts(data.as_ptr().cast::<u8>(), byte_len) };
    #[cfg(target_family = "wasm")]
    {
        prefault_bytes(bytes)
    }
    #[cfg(not(target_family = "wasm"))]
    {
        if byte_len < (64 << 20) {
            return prefault_bytes(bytes);
        }
        let threads = std::thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get).min(4);
        let chunk_size = (byte_len / threads).max(16 << 20);
        let mut acc = 0u8;
        std::thread::scope(|s| {
            let handles: Vec<_> = bytes.chunks(chunk_size).map(|c| s.spawn(move || prefault_bytes(c))).collect();
            for h in handles {
                if let Ok(v) = h.join() {
                    acc = acc.wrapping_add(v);
                }
            }
        });
        std::hint::black_box(acc)
    }
}

/// View any `&[T]` where `T: Pod` as raw bytes (little-endian host).
#[must_use]
#[inline]
pub fn as_bytes<T: Pod>(data: &[T]) -> &[u8] {
    // SAFETY: `T: Pod` guarantees no padding and initialized bytes.
    unsafe { std::slice::from_raw_parts(data.as_ptr().cast::<u8>(), std::mem::size_of_val(data)) }
}

/// Best-effort hint to drop clean OS page-cache pages for `path` (Linux `POSIX_FADV_DONTNEED`).
///
/// Useful in cold-I/O benchmarks and memory-bounded deployments. No-op on non-Linux targets or if
/// `path` cannot be opened.
pub fn evict_file_cache(path: &std::path::Path) {
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    {
        use std::os::unix::io::AsRawFd;
        const POSIX_FADV_DONTNEED: i32 = 4;
        unsafe extern "C" {
            fn posix_fadvise(fd: i32, offset: i64, len: i64, advice: i32) -> i32;
        }
        if let Ok(file) = std::fs::File::open(path) {
            // SAFETY: valid open file descriptor; offset=0, len=0 advises the entire file.
            unsafe {
                let _ = posix_fadvise(file.as_raw_fd(), 0, 0, POSIX_FADV_DONTNEED);
            }
        }
    }
    #[cfg(not(all(target_os = "linux", target_pointer_width = "64")))]
    {
        let _ = path;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vec_region_roundtrip() {
        let r: Region<u32> = vec![10, 20, 30].into();
        assert!(!r.is_mapped());
        assert_eq!(&*r, &[10, 20, 30]);
        assert!(r.owned_bytes() >= 12);
    }

    #[test]
    fn empty_region_is_safe() {
        let r: Region<u64> = Region::default();
        assert!(r.is_empty());
        assert_eq!(prefault(&r), 0);
        let c = r.clone();
        assert!(c.is_empty());
        assert_eq!(c.owned_bytes(), 0);
    }

    #[test]
    fn shared_bytes_and_unaligned_slice_roundtrip() {
        let raw_u8: Arc<[u8]> = Arc::from([1u8, 2, 3, 4]);
        let r_u8 = Region::from_shared_bytes(Arc::clone(&raw_u8));
        assert_eq!(&*r_u8, &[1, 2, 3, 4]);
        assert_eq!(r_u8.owned_bytes(), 0);
        let r_u8_clone = r_u8.clone();
        assert_eq!(r_u8.as_ptr(), r_u8_clone.as_ptr());

        // Construct a buffer with a deterministically misaligned offset for `u64`
        // regardless of the allocator's base alignment (e.g. under Miri).
        let vals: [u64; 2] = [0x1122_3344_5566_7788, 0xAABB_CCDD_EEFF_0011];
        let mut shared: Arc<[u8]> = Arc::from(vec![0xFFu8; 32]);
        let unalign_off = shared.as_ptr().align_offset(std::mem::align_of::<u64>()) + 1;
        Arc::get_mut(&mut shared).expect("unique Arc")[unalign_off..unalign_off + 16].copy_from_slice(as_bytes(&vals));
        let unaligned: Region<u64> = Region::from_shared_slice(shared, unalign_off, 2).expect("unaligned slice");
        assert_eq!(&*unaligned, &vals);
        assert!(unaligned.owned_bytes() >= 16);
    }

    #[test]
    fn shared_vec_aligned_slice_and_heap_clone_roundtrip() {
        // Heap clone deep-copies and drops independently (Miri-exercised without mmap).
        let heap: Region<u32> = vec![1, 2, 3, 4].into();
        let heap_clone = heap.clone();
        assert!(!heap_clone.is_mapped());
        assert_eq!(&*heap_clone, &[1, 2, 3, 4]);
        assert_ne!(heap.as_ptr(), heap_clone.as_ptr());
        assert_eq!(prefault(&heap), prefault(&heap_clone));

        // Aligned zero-copy and unaligned fallback paths for both `from_shared_vec` and `from_shared_slice`.
        // Compute aligned/misaligned offsets relative to each allocation's actual pointer because
        // `Vec<u8>` / `Arc<[u8]>` only guarantee 1-byte alignment (exercised by Miri).
        let vals: [u64; 2] = [0x0102_0304_0506_0708, 0xFEDC_BA98_7654_3210];
        let mut raw_vec = vec![0u8; 32];
        let vec_align_off = raw_vec.as_ptr().align_offset(std::mem::align_of::<u64>());
        raw_vec[vec_align_off..vec_align_off + 16].copy_from_slice(as_bytes(&vals));
        let shared_vec = Arc::new(raw_vec);
        let r_vec_aligned: Region<u64> =
            Region::from_shared_vec(Arc::clone(&shared_vec), vec_align_off, 2).expect("aligned vec");
        assert_eq!(&*r_vec_aligned, &vals);
        assert_eq!(r_vec_aligned.owned_bytes(), 0);
        let r_vec_clone = r_vec_aligned.clone();
        assert_eq!(r_vec_aligned.as_ptr(), r_vec_clone.as_ptr());

        let mut shared_slice: Arc<[u8]> = Arc::from(vec![0u8; 32]);
        let slice_align_off = shared_slice.as_ptr().align_offset(std::mem::align_of::<u64>());
        Arc::get_mut(&mut shared_slice).expect("unique Arc")[slice_align_off..slice_align_off + 16]
            .copy_from_slice(as_bytes(&vals));
        let r_slice_aligned: Region<u64> =
            Region::from_shared_slice(shared_slice, slice_align_off, 2).expect("aligned");
        assert_eq!(&*r_slice_aligned, &vals);
        assert_eq!(r_slice_aligned.owned_bytes(), 0);

        let mut unaligned_vec = vec![0xAAu8; 32];
        let vec_unalign_off = unaligned_vec.as_ptr().align_offset(std::mem::align_of::<u64>()) + 1;
        unaligned_vec[vec_unalign_off..vec_unalign_off + 16].copy_from_slice(as_bytes(&vals));
        let r_vec_unaligned: Region<u64> =
            Region::from_shared_vec(Arc::new(unaligned_vec), vec_unalign_off, 2).expect("unaligned vec");
        assert_eq!(&*r_vec_unaligned, &vals);
        assert!(r_vec_unaligned.owned_bytes() >= 16);

        // Empty and out-of-bounds / overflow validation.
        let empty_vec: Region<u64> = Region::from_shared_vec(Arc::clone(&shared_vec), 0, 0).expect("empty");
        assert!(empty_vec.is_empty());
        assert!(Region::<u64>::from_shared_vec(shared_vec, 24, 2).is_err());
        assert!(Region::<u64>::from_shared_slice(Arc::from([0u8; 8]), 0, usize::MAX).is_err());
    }

    #[cfg(feature = "mmap")]
    #[test]
    fn clone_is_zero_copy_for_mapped_and_deep_copy_for_heap() {
        let heap: Region<u32> = vec![1, 2, 3, 4].into();
        let heap_clone = heap.clone();
        assert!(!heap_clone.is_mapped());
        assert_eq!(&*heap_clone, &[1, 2, 3, 4]);
        assert_ne!(heap.as_ptr(), heap_clone.as_ptr());

        let path = std::env::temp_dir().join(format!("rgraph_region_clone_{}.bin", std::process::id()));
        let raw: [u32; 4] = [10, 20, 30, 40];
        std::fs::write(&path, as_bytes(&raw)).expect("write temp");
        let file = std::fs::File::open(&path).expect("open temp");
        // SAFETY: temporary file is owned by this test and not modified while mapped.
        let map = Arc::new(unsafe { Mmap::map(&file).expect("mmap") });
        let mapped: Region<u32> = Region::mapped(map, 0, 4).expect("mapped region");
        let mapped_clone = mapped.clone();
        assert!(mapped_clone.is_mapped());
        assert_eq!(mapped_clone.owned_bytes(), 0);
        assert_eq!(mapped.as_ptr(), mapped_clone.as_ptr());
        assert_eq!(&*mapped_clone, &raw);
        drop(mapped);
        drop(mapped_clone);
        drop(file);
        let _ = std::fs::remove_file(&path);
    }
}
