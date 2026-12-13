use std::io::{self, ErrorKind};

#[cfg(not(target_family = "wasm"))]
use super::PARALLEL_CHECKSUM_MIN_BYTES;
use super::header::section_slice;
use super::{ChecksumAlgo, SectionEntry};

fn verify_one_section(e: SectionEntry, slice: &[u8], algo: ChecksumAlgo) -> io::Result<()> {
    let actual = algo.hash(slice);
    if actual != e.checksum {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "{} checksum mismatch in section {}: expected {:#018x}, got {:#018x}",
                algo.name(),
                e.kind.name(),
                e.checksum,
                actual
            ),
        ));
    }
    Ok(())
}

pub(super) fn verify_sections_parallel(map: &[u8], entries: &[SectionEntry], algo: ChecksumAlgo) -> io::Result<()> {
    #[cfg(target_family = "wasm")]
    {
        for &e in entries {
            let slice = section_slice(map, e)?;
            verify_one_section(e, slice, algo)?;
        }
        Ok(())
    }
    #[cfg(not(target_family = "wasm"))]
    {
        let mut large: Vec<(SectionEntry, &[u8])> = Vec::new();
        for &e in entries {
            let slice = section_slice(map, e)?;
            if slice.len() >= PARALLEL_CHECKSUM_MIN_BYTES {
                large.push((e, slice));
            } else {
                verify_one_section(e, slice, algo)?;
            }
        }
        match large.len() {
            0 => {}
            1 => {
                let (e, slice) = large[0];
                verify_one_section(e, slice, algo)?;
            }
            _ => {
                std::thread::scope(|scope| -> io::Result<()> {
                    let handles: Vec<_> = large
                        .into_iter()
                        .map(|(e, slice)| scope.spawn(move || verify_one_section(e, slice, algo)))
                        .collect();
                    for h in handles {
                        h.join().map_err(|_| io::Error::other("checksum verification worker panicked"))??;
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    }
}

pub(super) fn verify_dict_offsets(off: &[u64], blob_len: usize, label: &str) -> io::Result<()> {
    let Some(&last) = off.last() else {
        return Ok(());
    };
    if off[0] != 0 || last > blob_len as u64 {
        return Err(io::Error::new(ErrorKind::InvalidData, format!("{label}: offset bounds exceed blob length")));
    }
    for win in off.windows(2) {
        if win[0] > win[1] {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("{label}: non-monotonic offsets")));
        }
    }
    Ok(())
}
