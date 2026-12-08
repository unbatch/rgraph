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

/// Plain-old-data marker: every bit pattern is valid, with no padding or drop glue.
///
/// # Safety
///
/// Implementors must have no padding bytes, no invalid bit patterns, and no `Drop` glue.
pub unsafe trait Pod: Copy + 'static {}

unsafe impl Pod for u8 {}
unsafe impl Pod for u16 {}
unsafe impl Pod for u32 {}
unsafe impl Pod for u64 {}
unsafe impl Pod for i32 {}
unsafe impl Pod for i64 {}
unsafe impl Pod for f32 {}
unsafe impl Pod for f64 {}

enum Owner {
    /// Owned heap allocation stored as raw parts so moving `Region` never retags `ptr`.
    Heap { cap: usize },
    /// Shared immutable byte buffer (used for in-memory / WASM snapshots without `mmap`).
    #[allow(dead_code)]
    Shared(Arc<[u8]>),
    /// Shared immutable `Vec<u8>` buffer transferring ownership without copying into `Arc<[u8]>`.
    #[allow(dead_code)]
    SharedVec(Arc<Vec<u8>>),
    #[cfg(feature = "mmap")]
    #[allow(dead_code)]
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

// Pointee is immutable for the lifetime of the region and all owners are `Send + Sync`.
unsafe impl<T: Pod + Send + Sync> Send for Region<T> {}
unsafe impl<T: Pod + Send + Sync> Sync for Region<T> {}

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
    #[allow(dead_code)]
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
        let start = map.as_ptr().wrapping_add(offset);
        if !(start as usize).is_multiple_of(std::mem::align_of::<T>()) {
            return Err(bad("snapshot section is not aligned for element type"));
        }
        Ok(Self { ptr: start.cast(), len, owner: Owner::Map(map) })
    }

    /// View `len` elements starting `offset` bytes into a shared `Arc<Vec<u8>>` buffer without
    /// duplicating the underlying byte vector.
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
        if (start as usize).is_multiple_of(std::mem::align_of::<T>()) {
            return Ok(Self { ptr: start.cast(), len, owner: Owner::SharedVec(buf) });
        }
        let mut aligned: Vec<T> = Vec::with_capacity(len);
        // SAFETY: `T: Pod` allows any bit pattern, `aligned` has capacity `len`, and `offset..end`
        // was bounds-checked against `buf.len()` above.
        unsafe {
            std::ptr::copy_nonoverlapping(start, aligned.as_mut_ptr().cast::<u8>(), bytes);
            aligned.set_len(len);
        }
        Ok(Self::from(aligned))
    }

    /// View `len` elements starting `offset` bytes into a shared `Arc<[u8]>` buffer.
    ///
    /// Uses a zero-copy slice when the buffer pointer at `offset` is naturally aligned for `T`,
    /// and transparently copies into an aligned `Vec<T>` if the caller's byte buffer is unaligned
    /// (for example, a 4-byte-aligned allocation on `wasm32` holding `u64` elements).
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
        if (start as usize).is_multiple_of(std::mem::align_of::<T>()) {
            return Ok(Self { ptr: start.cast(), len, owner: Owner::Shared(buf) });
        }
        // Fallback for unaligned byte buffers: copy bytes into a properly aligned Vec<T>.
        let mut aligned: Vec<T> = Vec::with_capacity(len);
        // SAFETY: `T: Pod` allows any bit pattern, `aligned` has capacity `len`, and `offset..end`
        // was bounds-checked against `buf.len()` above.
        unsafe {
            std::ptr::copy_nonoverlapping(start, aligned.as_mut_ptr().cast::<u8>(), bytes);
            aligned.set_len(len);
        }
        Ok(Self::from(aligned))
    }

    /// Advise the OS kernel that this mapped region will be accessed randomly (cold sections
    /// such as display names or attribute blobs). No-op for heap/shared regions or non-Unix.
    #[allow(clippy::unused_self)]
    pub fn advise_random(&self) {
        #[cfg(all(unix, feature = "mmap"))]
        if let Owner::Map(ref map) = self.owner {
            let bytes = self.len.saturating_mul(std::mem::size_of::<T>());
            if bytes > 0 {
                let offset = (self.ptr as usize).saturating_sub(map.as_ptr() as usize);
                let _ = map.advise_range(memmap2::Advice::Random, offset, bytes);
            }
        }
    }

    /// Advise the OS kernel that this mapped region will be read sequentially during warmup.
    #[allow(clippy::unused_self)]
    pub fn advise_willneed(&self) {
        #[cfg(all(unix, feature = "mmap"))]
        if let Owner::Map(ref map) = self.owner {
            let bytes = self.len.saturating_mul(std::mem::size_of::<T>());
            if bytes > 0 {
                let offset = (self.ptr as usize).saturating_sub(map.as_ptr() as usize);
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
    #[allow(clippy::unused_self)]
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

        // Construct a buffer with a 1-byte prefix so offset=1 is misaligned for u64.
        let vals: [u64; 2] = [0x1122_3344_5566_7788, 0xAABB_CCDD_EEFF_0011];
        let mut buf = vec![0xFFu8];
        buf.extend_from_slice(as_bytes(&vals));
        let shared: Arc<[u8]> = Arc::from(buf);
        let unaligned: Region<u64> = Region::from_shared_slice(shared, 1, 2).expect("unaligned slice");
        assert_eq!(&*unaligned, &vals);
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
