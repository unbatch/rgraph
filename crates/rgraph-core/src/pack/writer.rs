use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(not(target_family = "wasm"))]
use super::PARALLEL_CHECKSUM_MIN_BYTES;
use super::header::{
    check_entry_file_bounds, decode_hot_col_manifest, encode_graph_stats, encode_header_and_directory,
    encode_named_hot_cols, read_entry_bytes_from_file, read_snapshot_header_from_file,
};
use super::{
    COMPAT_FLAG_CHECKSUM_CRC32C, COMPAT_FLAG_SORTED_CSR, ChecksumAlgo, DIR_ENTRY_BYTES, GRAPH_STATS_BYTES,
    HEADER_FIXED_BYTES, INCOMPAT_FLAG_COMPRESSED_CSR, MAX_SECTION_COUNT, PackOptions, SECTION_ALIGN, SECTION_OPTIONAL,
    SectionEntry, SectionKind, align_up,
};
use crate::csr_codec::{self, RowEncodeScratch, RowRuns};
use crate::graph::{CsrStorage, FORWARD, NodeId, TYPE_MASK};
use crate::hash::{FNV1A_64_OFFSET, crc32c_update, fnv1a_64_update};
use crate::hot_cols::{HotColData, HotColScope, NamedHotCol};
use crate::label_index::LabelIndex;
use crate::region::{Pod, as_bytes};
use crate::schema::Schema;
use crate::snapshot::{KEY_RADIX_MIN_NODES, KEY_RADIX_STRIDE, Provenance, Snapshot, build_key_radix};

struct PendingSection<'a> {
    kind: SectionKind,
    elem_size: u32,
    elem_len: u64,
    bytes: &'a [u8],
}

impl<'a> PendingSection<'a> {
    #[expect(clippy::cast_possible_truncation, reason = "Pod primitive element sizes are at most 8 bytes")]
    fn from_slice<T: Pod>(kind: SectionKind, data: &'a [T]) -> Self {
        Self { kind, elem_size: std::mem::size_of::<T>() as u32, elem_len: data.len() as u64, bytes: as_bytes(data) }
    }
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Atomically serialize `snapshot` into an `RGRAPH01` binary file at `path` using the default
/// options ([`ChecksumAlgo::Crc32c`], compressed label index).
///
/// Writes to a sibling temporary file, flushes and fsyncs, then renames into place.
///
/// # Errors
///
/// Returns an I/O error if creating, writing, syncing, or renaming the snapshot file fails.
pub fn write_snapshot(snapshot: &Snapshot, path: &Path) -> io::Result<u64> {
    write_snapshot_with_options(snapshot, path, PackOptions::default())
}

/// Atomically serialize `snapshot` into an `RGRAPH01` binary file at `path` using the requested
/// section [`ChecksumAlgo`].
///
/// # Errors
///
/// Returns an I/O error if creating, writing, syncing, or renaming the snapshot file fails.
pub fn write_snapshot_with_checksum(snapshot: &Snapshot, path: &Path, algo: ChecksumAlgo) -> io::Result<u64> {
    write_snapshot_with_options(snapshot, path, PackOptions { checksum: algo, ..PackOptions::default() })
}

/// Atomically serialize `snapshot` into a binary file at `path` using custom [`PackOptions`].
///
/// Writes to a sibling temporary file, flushes and fsyncs, then renames into place.
///
/// # Errors
///
/// Returns an I/O error if creating, writing, syncing, or renaming the snapshot file fails.
pub fn write_snapshot_with_options(snapshot: &Snapshot, path: &Path, opts: PackOptions) -> io::Result<u64> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.{}.{seq}.tmp",
        path.file_name().and_then(|s| s.to_str()).unwrap_or("snapshot"),
        std::process::id()
    );
    let tmp_path = path.with_file_name(tmp_name);

    let result = (|| -> io::Result<u64> {
        let file = File::create(&tmp_path)?;
        let mut w = BufWriter::with_capacity(1 << 20, file);
        let written = write_snapshot_to_writer(snapshot, &mut w, opts)?;
        w.flush()?;
        w.into_inner().map_err(io::IntoInnerError::into_error)?.sync_all()?;
        Ok(written)
    })();

    match result {
        Ok(total_bytes) => {
            if let Err(e) = fs::rename(&tmp_path, path) {
                let _ = fs::remove_file(&tmp_path);
                return Err(e);
            }
            Ok(total_bytes)
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

/// Serialize `snapshot` into an in-memory `RGRAPH01` byte vector using [`PackOptions::default`].
///
/// # Errors
///
/// Returns an I/O error if encoding fails.
pub fn write_snapshot_to_vec(snapshot: &Snapshot) -> io::Result<Vec<u8>> {
    write_snapshot_to_vec_with_options(snapshot, PackOptions::default())
}

/// Serialize `snapshot` into an in-memory `RGRAPH01` byte vector using `algo`.
///
/// # Errors
///
/// Returns an I/O error if encoding fails.
pub fn write_snapshot_to_vec_with_checksum(snapshot: &Snapshot, algo: ChecksumAlgo) -> io::Result<Vec<u8>> {
    write_snapshot_to_vec_with_options(snapshot, PackOptions { checksum: algo, ..PackOptions::default() })
}

/// Serialize `snapshot` into an in-memory byte vector using custom [`PackOptions`].
///
/// # Errors
///
/// Returns an I/O error if encoding fails.
pub fn write_snapshot_to_vec_with_options(snapshot: &Snapshot, opts: PackOptions) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let _ = write_snapshot_to_writer(snapshot, &mut out, opts)?;
    Ok(out)
}

/// Describe one section whose payload is either an in-memory slice, a file on disk,
/// a temporary sidecar file (unlinked immediately after appending), or a byte range inside an
/// existing snapshot file, used to stream finalized snapshots with O(1) RAM.
pub(crate) enum StreamingSectionSource<'a> {
    Bytes(&'a [u8]),
    TempFile(&'a Path),
    FileRange { path: &'a Path, offset: u64, byte_len: u64 },
}

pub(crate) struct StreamingSectionSpec<'a> {
    pub kind: SectionKind,
    pub elem_size: u32,
    pub elem_len: u64,
    pub byte_len: u64,
    pub checksum: u64,
    pub source: StreamingSectionSource<'a>,
}

/// Single-pass `RGRAPH01` streaming snapshot writer with `seek(0)` header backfill.
///
/// Reserves `align_up(meta_end, 64)` zero bytes at offset 0 of the sibling `.tmp` file, streams
/// sections straight into `.tmp` (including inline checksummed sections with zero temp files, and
/// immediate unlinking of temp sidecars), then seeks back to offset 0 to write the finalized
/// header, section directory, and `header_dir_checksum` before atomic rename.
pub(crate) struct StreamingSnapshotWriter {
    out_path: PathBuf,
    tmp_path: PathBuf,
    w: Option<BufWriter<File>>,
    copy_buf: Vec<u8>,
    header_flags: u32,
    checksum_algo: ChecksumAlgo,
    dataset_len: usize,
    max_sections: usize,
    reserved_header_bytes: u64,
    written: u64,
    entries: Vec<SectionEntry>,
    committed: bool,
}

impl Drop for StreamingSnapshotWriter {
    fn drop(&mut self) {
        self.w = None;
        if !self.committed {
            let _ = fs::remove_file(&self.tmp_path);
        }
    }
}

/// Active inline section writer streaming bytes directly into `.tmp` with on-the-fly checksumming.
pub(crate) struct InlineSectionWriter<'a> {
    parent: &'a mut StreamingSnapshotWriter,
    kind: SectionKind,
    elem_size: u32,
    start_offset: u64,
    crc_state: u32,
    fnv_state: u64,
    bytes_written: u64,
}

impl InlineSectionWriter<'_> {
    #[inline]
    pub(crate) fn write_bytes(&mut self, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        if let Some(ref mut w) = self.parent.w {
            w.write_all(data)?;
        }
        match self.parent.checksum_algo {
            ChecksumAlgo::Crc32c => self.crc_state = crc32c_update(self.crc_state, data),
            ChecksumAlgo::Fnv1a64 => self.fnv_state = fnv1a_64_update(self.fnv_state, data),
        }
        self.bytes_written += data.len() as u64;
        Ok(())
    }

    pub(crate) fn finish(self, elem_len: u64) -> u64 {
        let checksum = match self.parent.checksum_algo {
            ChecksumAlgo::Crc32c => u64::from(self.crc_state),
            ChecksumAlgo::Fnv1a64 => self.fnv_state,
        };
        let flags = if self.kind.is_optional() { SECTION_OPTIONAL } else { 0 };
        self.parent.written = self.start_offset + self.bytes_written;
        self.parent.entries.push(SectionEntry {
            kind: self.kind,
            elem_size: self.elem_size,
            offset: self.start_offset,
            elem_len,
            checksum,
            flags,
        });
        self.bytes_written
    }
}

impl StreamingSnapshotWriter {
    pub(crate) fn create(
        out_path: &Path,
        dataset_len: usize,
        header_flags: u32,
        checksum_algo: ChecksumAlgo,
        max_sections: usize,
    ) -> io::Result<Self> {
        if max_sections > MAX_SECTION_COUNT {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("section count {max_sections} exceeds maximum {MAX_SECTION_COUNT}"),
            ));
        }
        if let Some(parent) = out_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(
            ".{}.{}.{seq}.tmp",
            out_path.file_name().and_then(|s| s.to_str()).unwrap_or("snapshot"),
            std::process::id()
        );
        let tmp_path = out_path.with_file_name(tmp_name);

        let header_end = align_up((HEADER_FIXED_BYTES + dataset_len) as u64, 8);
        let dir_end = header_end + (max_sections * DIR_ENTRY_BYTES) as u64;
        let meta_end = dir_end + 8;
        let reserved_header_bytes = align_up(meta_end, SECTION_ALIGN);

        let file = File::create(&tmp_path)?;
        let mut w = BufWriter::with_capacity(1 << 20, file);
        let reserved_usize = usize::try_from(reserved_header_bytes)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "reserved header size exceeds usize"))?;
        if let Err(e) = write_zeros(&mut w, reserved_usize) {
            drop(w);
            let _ = fs::remove_file(&tmp_path);
            return Err(e);
        }

        Ok(Self {
            out_path: out_path.to_path_buf(),
            tmp_path,
            w: Some(w),
            copy_buf: vec![0u8; 1 << 20],
            header_flags,
            checksum_algo,
            dataset_len,
            max_sections,
            reserved_header_bytes,
            written: reserved_header_bytes,
            entries: Vec::with_capacity(max_sections),
            committed: false,
        })
    }

    fn align_cursor(&mut self) -> io::Result<u64> {
        let aligned = align_up(self.written, SECTION_ALIGN);
        if aligned > self.written {
            if let Some(ref mut w) = self.w {
                let pad = usize::try_from(aligned - self.written).unwrap_or(0);
                write_zeros(w, pad)?;
            }
            self.written = aligned;
        }
        Ok(self.written)
    }

    pub(crate) fn begin_inline_section(
        &mut self,
        kind: SectionKind,
        elem_size: u32,
    ) -> io::Result<InlineSectionWriter<'_>> {
        let start_offset = self.align_cursor()?;
        Ok(InlineSectionWriter {
            parent: self,
            kind,
            elem_size,
            start_offset,
            crc_state: 0,
            fnv_state: FNV1A_64_OFFSET,
            bytes_written: 0,
        })
    }

    pub(crate) fn write_bytes_section(
        &mut self,
        kind: SectionKind,
        elem_size: u32,
        elem_len: u64,
        bytes: &[u8],
    ) -> io::Result<()> {
        let offset = self.align_cursor()?;
        let checksum = self.checksum_algo.hash(bytes);
        if let Some(ref mut w) = self.w {
            w.write_all(bytes)?;
        }
        self.written += bytes.len() as u64;
        let flags = if kind.is_optional() { SECTION_OPTIONAL } else { 0 };
        self.entries.push(SectionEntry { kind, elem_size, offset, elem_len, checksum, flags });
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal streaming section emitter passes section metadata directly"
    )]
    pub(crate) fn write_file_section(
        &mut self,
        kind: SectionKind,
        elem_size: u32,
        elem_len: u64,
        byte_len: u64,
        checksum: u64,
        path: &Path,
        unlink_after: bool,
    ) -> io::Result<()> {
        let offset = self.align_cursor()?;
        let mut copied = 0u64;
        {
            let mut src = File::open(path)?;
            let w = self.w.as_mut().ok_or_else(|| io::Error::other("streaming snapshot writer already finished"))?;
            loop {
                let n = src.read(&mut self.copy_buf)?;
                if n == 0 {
                    break;
                }
                w.write_all(&self.copy_buf[..n])?;
                copied += n as u64;
            }
        }
        if unlink_after {
            let _ = fs::remove_file(path);
        }
        if copied != byte_len {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("streaming section {} size mismatch: expected {byte_len}, copied {copied}", kind.name()),
            ));
        }
        self.written += copied;
        let flags = if kind.is_optional() { SECTION_OPTIONAL } else { 0 };
        self.entries.push(SectionEntry { kind, elem_size, offset, elem_len, checksum, flags });
        Ok(())
    }

    pub(crate) fn write_spec(&mut self, sec: &StreamingSectionSpec<'_>) -> io::Result<()> {
        match sec.source {
            StreamingSectionSource::Bytes(slice) => {
                if slice.len() as u64 != sec.byte_len {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "streaming section {} size mismatch: expected {}, got {}",
                            sec.kind.name(),
                            sec.byte_len,
                            slice.len()
                        ),
                    ));
                }
                let offset = self.align_cursor()?;
                if let Some(ref mut w) = self.w {
                    w.write_all(slice)?;
                }
                self.written += slice.len() as u64;
                let flags = if sec.kind.is_optional() { SECTION_OPTIONAL } else { 0 };
                self.entries.push(SectionEntry {
                    kind: sec.kind,
                    elem_size: sec.elem_size,
                    offset,
                    elem_len: sec.elem_len,
                    checksum: sec.checksum,
                    flags,
                });
                Ok(())
            }
            StreamingSectionSource::TempFile(path) => {
                self.write_file_section(sec.kind, sec.elem_size, sec.elem_len, sec.byte_len, sec.checksum, path, true)
            }
            StreamingSectionSource::FileRange { path, offset: src_off, byte_len } => {
                if byte_len != sec.byte_len {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "streaming section {} range mismatch: expected {}, got {}",
                            sec.kind.name(),
                            sec.byte_len,
                            byte_len
                        ),
                    ));
                }
                let dst_offset = self.align_cursor()?;
                if byte_len > 0 {
                    let mut src = File::open(path)?;
                    src.seek(SeekFrom::Start(src_off))?;
                    let w = self
                        .w
                        .as_mut()
                        .ok_or_else(|| io::Error::other("streaming snapshot writer already finished"))?;
                    let mut rem = byte_len;
                    while rem > 0 {
                        let want = usize::try_from(rem.min(self.copy_buf.len() as u64)).unwrap_or(self.copy_buf.len());
                        let n = src.read(&mut self.copy_buf[..want])?;
                        if n == 0 {
                            return Err(io::Error::new(
                                ErrorKind::UnexpectedEof,
                                format!("unexpected EOF while copying section {}", sec.kind.name()),
                            ));
                        }
                        w.write_all(&self.copy_buf[..n])?;
                        rem -= n as u64;
                        self.written += n as u64;
                    }
                }
                let flags = if sec.kind.is_optional() { SECTION_OPTIONAL } else { 0 };
                self.entries.push(SectionEntry {
                    kind: sec.kind,
                    elem_size: sec.elem_size,
                    offset: dst_offset,
                    elem_len: sec.elem_len,
                    checksum: sec.checksum,
                    flags,
                });
                Ok(())
            }
        }
    }

    pub(crate) fn finish(mut self, provenance: &Provenance) -> io::Result<u64> {
        if self.entries.len() > self.max_sections {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("emitted {} sections, exceeding reserved {}", self.entries.len(), self.max_sections),
            ));
        }
        if provenance.dataset.len() != self.dataset_len {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "dataset length changed after StreamingSnapshotWriter::create",
            ));
        }
        let total_bytes = self.align_cursor()?;
        let (hdr_buf, _) =
            encode_header_and_directory(self.header_flags, provenance, &self.entries, self.checksum_algo);
        if hdr_buf.len() as u64 > self.reserved_header_bytes {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "finalized RGRAPH01 header exceeds reserved header region",
            ));
        }
        {
            let mut w = self.w.take().ok_or_else(|| io::Error::other("streaming snapshot writer already finished"))?;
            w.flush()?;
            let mut file = w.into_inner().map_err(io::IntoInnerError::into_error)?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&hdr_buf)?;
            file.sync_all()?;
        }

        fs::rename(&self.tmp_path, &self.out_path)?;
        self.committed = true;
        Ok(total_bytes)
    }
}

fn write_streaming_snapshot_with_flags(
    out_path: &Path,
    provenance: &Provenance,
    header_flags: u32,
    checksum_algo: ChecksumAlgo,
    sections: &[StreamingSectionSpec<'_>],
) -> io::Result<u64> {
    let mut writer = StreamingSnapshotWriter::create(
        out_path,
        provenance.dataset.len(),
        header_flags,
        checksum_algo,
        sections.len(),
    )?;
    for sec in sections {
        writer.write_spec(sec)?;
    }
    writer.finish(provenance)
}

#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
fn write_snapshot_to_writer<W: Write>(snapshot: &Snapshot, w: &mut W, opts: PackOptions) -> io::Result<u64> {
    snapshot.schema.validate()?;
    let schema_bytes = snapshot.schema.to_bytes();
    let algo = opts.checksum;

    let (arc_weights, degree, label, penalty) = snapshot.graph.raw_node_and_weight_parts();
    let emit_penalty: &[f32] = if snapshot.schema.degree_penalty_alpha == 0.0 { &[] } else { penalty };
    let (arc_timestamps, arc_amounts, node_hot_codes, node_hot_scores) = snapshot.graph.raw_hot_parts();
    let (key_blob, key_off, key_hashes, key_nodes, name_blob, name_off) = snapshot.raw_key_and_name_parts();
    let (na_dict, na_nodes, na_names, na_tags, na_values) = snapshot.node_attrs.raw_parts();
    let (na_dict_blob, na_dict_off) = na_dict.raw_parts();
    let (ea_dict, ea_pairs, ea_etypes, ea_names, ea_tags, ea_values) = snapshot.edge_attrs.raw_parts();
    let (ea_dict_blob, ea_dict_off) = ea_dict.raw_parts();

    let (hot_manifest_bytes, hot_data_bytes) = if snapshot.graph.named_hot_cols().is_empty() {
        (Vec::new(), Vec::new())
    } else {
        encode_named_hot_cols(snapshot.graph.named_hot_cols())
    };
    let built_label_index: Option<LabelIndex> =
        if opts.write_label_index && !label.is_empty() && !snapshot.has_label_index() {
            Some(LabelIndex::build(label))
        } else {
            None
        };
    let label_index_bytes: &[u8] = if opts.write_label_index {
        if let Some(ref built) = built_label_index { built.as_bytes() } else { snapshot.label_index().as_bytes() }
    } else {
        &[]
    };
    let built_key_radix: Vec<u64> = if snapshot.graph.node_count() >= KEY_RADIX_MIN_NODES
        && !key_hashes.is_empty()
        && snapshot.raw_key_radix().is_empty()
    {
        build_key_radix(key_hashes)
    } else {
        Vec::new()
    };
    let key_radix_slice: &[u64] =
        if snapshot.raw_key_radix().is_empty() { &built_key_radix } else { snapshot.raw_key_radix() };
    let graph_stats_bytes = encode_graph_stats(snapshot.graph.min_explicit_weight());

    let mut sections = Vec::with_capacity(36);
    sections.push(PendingSection::from_slice(SectionKind::SchemaBlob, &schema_bytes));
    let is_compressed = match snapshot.graph.csr_storage() {
        CsrStorage::Flat { off, adj, etype } => {
            let (off_bytes, off_elem_size, off_elem_len) = off.as_section_bytes();
            sections.push(PendingSection {
                kind: SectionKind::CsrOff,
                elem_size: off_elem_size,
                elem_len: off_elem_len,
                bytes: off_bytes,
            });
            sections.push(PendingSection::from_slice(SectionKind::CsrAdj, adj));
            sections.push(PendingSection::from_slice(SectionKind::CsrEtype, etype));
            false
        }
        CsrStorage::Compressed { byte_off, data, arc_off, .. } => {
            if let Some(ao) = arc_off {
                let (ao_bytes, ao_elem_size, ao_elem_len) = ao.as_section_bytes();
                sections.push(PendingSection {
                    kind: SectionKind::CsrOff,
                    elem_size: ao_elem_size,
                    elem_len: ao_elem_len,
                    bytes: ao_bytes,
                });
            }
            let (bo_bytes, bo_elem_size, bo_elem_len) = byte_off.as_section_bytes();
            sections.push(PendingSection {
                kind: SectionKind::CsrCompOff,
                elem_size: bo_elem_size,
                elem_len: bo_elem_len,
                bytes: bo_bytes,
            });
            sections.push(PendingSection::from_slice(SectionKind::CsrCompData, data));
            true
        }
    };
    sections.extend([
        PendingSection::from_slice(SectionKind::CsrArcWeights, arc_weights),
        PendingSection::from_slice(SectionKind::NodeDegree, degree),
        PendingSection::from_slice(SectionKind::NodeLabel, label),
        PendingSection::from_slice(SectionKind::NodePenalty, emit_penalty),
        PendingSection::from_slice(SectionKind::KeyBlob, key_blob),
        PendingSection::from_slice(SectionKind::KeyOff, key_off),
        PendingSection::from_slice(SectionKind::KeyHashes, key_hashes),
        PendingSection::from_slice(SectionKind::KeyNodes, key_nodes),
        PendingSection::from_slice(SectionKind::NameBlob, name_blob),
        PendingSection::from_slice(SectionKind::NameOff, name_off),
        PendingSection::from_slice(SectionKind::NodeAttrDictBlob, na_dict_blob),
        PendingSection::from_slice(SectionKind::NodeAttrDictOff, na_dict_off),
        PendingSection::from_slice(SectionKind::NodeAttrNodes, na_nodes),
        PendingSection::from_slice(SectionKind::NodeAttrNames, na_names),
        PendingSection::from_slice(SectionKind::NodeAttrTags, na_tags),
        PendingSection::from_slice(SectionKind::NodeAttrValues, na_values),
        PendingSection::from_slice(SectionKind::EdgeAttrDictBlob, ea_dict_blob),
        PendingSection::from_slice(SectionKind::EdgeAttrDictOff, ea_dict_off),
        PendingSection::from_slice(SectionKind::EdgeAttrPairs, ea_pairs),
        PendingSection::from_slice(SectionKind::EdgeAttrEtypes, ea_etypes),
        PendingSection::from_slice(SectionKind::EdgeAttrNames, ea_names),
        PendingSection::from_slice(SectionKind::EdgeAttrTags, ea_tags),
        PendingSection::from_slice(SectionKind::EdgeAttrValues, ea_values),
    ]);
    if !arc_timestamps.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::CsrArcTimestamps, arc_timestamps));
    }
    if !arc_amounts.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::CsrArcAmounts, arc_amounts));
    }
    if !node_hot_codes.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::NodeHotCodes, node_hot_codes));
    }
    if !node_hot_scores.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::NodeHotScores, node_hot_scores));
    }
    if !hot_manifest_bytes.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::HotColManifest, &hot_manifest_bytes));
        sections.push(PendingSection::from_slice(SectionKind::HotColData, &hot_data_bytes));
    }
    if !label_index_bytes.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::LabelIndex, label_index_bytes));
    }
    if !key_radix_slice.is_empty() {
        sections.push(PendingSection::from_slice(SectionKind::KeyRadixIndex, key_radix_slice));
    }
    sections.push(PendingSection::from_slice(SectionKind::GraphStats, &graph_stats_bytes));

    let dataset_bytes = snapshot.provenance.dataset.as_bytes();
    let header_end = align_up((HEADER_FIXED_BYTES + dataset_bytes.len()) as u64, 8);
    let dir_end = header_end + (sections.len() * DIR_ENTRY_BYTES) as u64;
    let meta_end = dir_end + 8;

    let mut checksums = vec![0u64; sections.len()];
    #[cfg(target_family = "wasm")]
    {
        for (idx, sec) in sections.iter().enumerate() {
            checksums[idx] = algo.hash(sec.bytes);
        }
    }
    #[cfg(not(target_family = "wasm"))]
    {
        let mut large_indices = Vec::new();
        for (idx, sec) in sections.iter().enumerate() {
            if sec.bytes.len() >= PARALLEL_CHECKSUM_MIN_BYTES {
                large_indices.push(idx);
            } else {
                checksums[idx] = algo.hash(sec.bytes);
            }
        }
        match large_indices.as_slice() {
            [] => {}
            &[idx] => {
                checksums[idx] = algo.hash(sections[idx].bytes);
            }
            many => {
                std::thread::scope(|s| -> io::Result<()> {
                    let handles: Vec<_> = many
                        .iter()
                        .map(|&idx| {
                            let bytes = sections[idx].bytes;
                            (idx, s.spawn(move || algo.hash(bytes)))
                        })
                        .collect();
                    for (idx, h) in handles {
                        checksums[idx] = h.join().map_err(|_| io::Error::other("checksum worker panicked"))?;
                    }
                    Ok(())
                })?;
            }
        }
    }

    let mut cursor = align_up(meta_end, SECTION_ALIGN);
    let mut entries = Vec::with_capacity(sections.len());
    for (sec, checksum) in sections.iter().zip(checksums) {
        let offset = cursor;
        let flags = if sec.kind.is_optional() { SECTION_OPTIONAL } else { 0 };
        entries.push(SectionEntry {
            kind: sec.kind,
            elem_size: sec.elem_size,
            offset,
            elem_len: sec.elem_len,
            checksum,
            flags,
        });
        cursor = align_up(offset + sec.bytes.len() as u64, SECTION_ALIGN);
    }

    let mut header_flags = if snapshot.graph.is_sorted_csr() || is_compressed { COMPAT_FLAG_SORTED_CSR } else { 0u32 };
    if is_compressed {
        header_flags |= INCOMPAT_FLAG_COMPRESSED_CSR;
    }
    if algo == ChecksumAlgo::Crc32c {
        header_flags |= COMPAT_FLAG_CHECKSUM_CRC32C;
    }

    let (hdr_buf, mut written) = encode_header_and_directory(header_flags, &snapshot.provenance, &entries, algo);
    w.write_all(&hdr_buf)?;

    for (sec, entry) in sections.iter().zip(&entries) {
        if entry.offset > written {
            let pad = usize::try_from(entry.offset - written)
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "section padding exceeds usize"))?;
            write_zeros(w, pad)?;
            written = entry.offset;
        }
        w.write_all(sec.bytes)?;
        written += sec.bytes.len() as u64;
    }
    if cursor > written {
        let pad = usize::try_from(cursor - written)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "trailer padding exceeds usize"))?;
        write_zeros(w, pad)?;
        written = cursor;
    }

    Ok(written)
}

fn write_zeros<W: Write>(w: &mut W, mut count: usize) -> io::Result<()> {
    const ZEROS: [u8; 64] = [0u8; 64];
    while count > 0 {
        let n = count.min(ZEROS.len());
        w.write_all(&ZEROS[..n])?;
        count -= n;
    }
    Ok(())
}

/// Incrementally replace edges of the edge types specified in `refresh_mask` while preserving
/// the exact node set, node keys, display names, node attributes, and all untouched edge types.
#[must_use]
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn refresh_snapshot_edges(
    base: &Snapshot,
    refresh_mask: u64,
    new_edges: &[(NodeId, NodeId, crate::schema::EdgeTypeId, Option<f32>)],
    new_edge_attrs: crate::attrs::EdgeAttrsBuilder,
) -> Snapshot {
    let n = base.graph.node_count();
    let keep_ts = base.graph.has_arc_timestamps();
    let keep_amt = base.graph.has_arc_amounts();
    let base_degree = base.graph.raw_degree();
    let has_base_degree = !base_degree.is_empty();
    let cap = base.graph.arc_count() / 2 + new_edges.len();
    let mut combined: Vec<(NodeId, NodeId, crate::schema::EdgeTypeId, Option<f32>)> = Vec::with_capacity(cap);
    let mut combined_ts: Vec<i64> = if keep_ts { Vec::with_capacity(cap) } else { Vec::new() };
    let mut combined_amt: Vec<f64> = if keep_amt { Vec::with_capacity(cap) } else { Vec::new() };
    let base_arc_named: Vec<&NamedHotCol> =
        base.graph.named_hot_cols().iter().filter(|c| c.scope == HotColScope::Arc).collect();
    let mut combined_arc_named: Vec<crate::hot_cols::NamedEdgeHotInput> = base_arc_named
        .iter()
        .map(|col| match &col.data {
            HotColData::I64(_) => {
                crate::hot_cols::NamedEdgeHotInput::I64 { name: col.name.clone(), values: Vec::with_capacity(cap) }
            }
            HotColData::U32(_) => {
                crate::hot_cols::NamedEdgeHotInput::U32 { name: col.name.clone(), values: Vec::with_capacity(cap) }
            }
            HotColData::F32(_) => {
                crate::hot_cols::NamedEdgeHotInput::F32 { name: col.name.clone(), values: Vec::with_capacity(cap) }
            }
            HotColData::F64(_) => {
                crate::hot_cols::NamedEdgeHotInput::F64 { name: col.name.clone(), values: Vec::with_capacity(cap) }
            }
        })
        .collect();
    let mut removed_arcs: Vec<u32> = if has_base_degree { vec![0; n] } else { Vec::new() };
    let mut kept_arcs: Vec<u32> = if has_base_degree { vec![0; n] } else { Vec::new() };

    let n_u32 = u32::try_from(n).unwrap_or(u32::MAX);
    // Keep all forward stored edges from untouched edge types.
    for u in 0..n_u32 {
        base.graph.for_each_arc(u, |v, code, arc_opt| {
            if (code & FORWARD) == 0 {
                return true;
            }
            let et = code & TYPE_MASK;
            if et < 64 && (refresh_mask & (1u64 << et)) != 0 {
                if has_base_degree && u != v {
                    removed_arcs[u as usize] = removed_arcs[u as usize].saturating_add(1);
                    removed_arcs[v as usize] = removed_arcs[v as usize].saturating_add(1);
                }
                return true;
            }
            if has_base_degree && u != v {
                kept_arcs[u as usize] = kept_arcs[u as usize].saturating_add(1);
                kept_arcs[v as usize] = kept_arcs[v as usize].saturating_add(1);
            }
            let explicit_w = base.graph.arc_explicit_weight(arc_opt);
            combined.push((u, v, et, explicit_w));
            if keep_ts {
                let ts = base.graph.arc_timestamp(arc_opt).unwrap_or(crate::hot_cols::MISSING_TIMESTAMP);
                combined_ts.push(ts);
            }
            if keep_amt {
                let amt = base.graph.arc_amount(arc_opt).unwrap_or(crate::hot_cols::MISSING_AMOUNT);
                combined_amt.push(amt);
            }
            for (src_col, dst_col) in base_arc_named.iter().zip(&mut combined_arc_named) {
                match (&src_col.data, dst_col) {
                    (HotColData::I64(r), crate::hot_cols::NamedEdgeHotInput::I64 { values, .. }) => {
                        values.push(r.get(arc_opt).copied().unwrap_or(crate::hot_cols::MISSING_TIMESTAMP));
                    }
                    (HotColData::U32(r), crate::hot_cols::NamedEdgeHotInput::U32 { values, .. }) => {
                        values.push(r.get(arc_opt).copied().unwrap_or(crate::hot_cols::UNSET_NODE_CODE));
                    }
                    (HotColData::F32(r), crate::hot_cols::NamedEdgeHotInput::F32 { values, .. }) => {
                        values.push(r.get(arc_opt).copied().unwrap_or(crate::hot_cols::UNSET_NODE_SCORE));
                    }
                    (HotColData::F64(r), crate::hot_cols::NamedEdgeHotInput::F64 { values, .. }) => {
                        values.push(r.get(arc_opt).copied().unwrap_or(crate::hot_cols::MISSING_AMOUNT));
                    }
                    _ => {}
                }
            }
            true
        });
    }
    combined.extend_from_slice(new_edges);
    if keep_ts {
        combined_ts.resize(combined.len(), crate::hot_cols::MISSING_TIMESTAMP);
    }
    if keep_amt {
        combined_amt.resize(combined.len(), crate::hot_cols::MISSING_AMOUNT);
    }
    for dst_col in &mut combined_arc_named {
        match dst_col {
            crate::hot_cols::NamedEdgeHotInput::I64 { values, .. } => {
                values.resize(combined.len(), crate::hot_cols::MISSING_TIMESTAMP);
            }
            crate::hot_cols::NamedEdgeHotInput::U32 { values, .. } => {
                values.resize(combined.len(), crate::hot_cols::UNSET_NODE_CODE);
            }
            crate::hot_cols::NamedEdgeHotInput::F32 { values, .. } => {
                values.resize(combined.len(), crate::hot_cols::UNSET_NODE_SCORE);
            }
            crate::hot_cols::NamedEdgeHotInput::F64 { values, .. } => {
                values.resize(combined.len(), crate::hot_cols::MISSING_AMOUNT);
            }
        }
    }

    let explicit_degrees = if has_base_degree {
        let mut added_arcs = vec![0u32; n];
        for &(u, v, _, _) in new_edges {
            if u != v && (u as usize) < n && (v as usize) < n {
                added_arcs[u as usize] = added_arcs[u as usize].saturating_add(1);
                added_arcs[v as usize] = added_arcs[v as usize].saturating_add(1);
            }
        }
        let mut adjusted = Vec::with_capacity(n);
        let mut matches_csr = true;
        for i in 0..n {
            let deg = base_degree[i].saturating_sub(removed_arcs[i]).saturating_add(added_arcs[i]);
            if deg != kept_arcs[i].saturating_add(added_arcs[i]) {
                matches_csr = false;
            }
            adjusted.push(deg);
        }
        if matches_csr { None } else { Some(adjusted) }
    } else {
        None
    };

    let labels: Vec<u8> = (0..n_u32).map(|u| base.graph.label(u)).collect();
    let node_named = base.graph.clone_node_named_hot_cols();
    let mut new_graph = if combined_arc_named.is_empty() && node_named.is_empty() {
        crate::graph::build_csr_with_hot_cols(
            &base.schema,
            n,
            labels,
            &combined,
            explicit_degrees,
            keep_ts.then_some(combined_ts.as_slice()),
            keep_amt.then_some(combined_amt.as_slice()),
            None,
            None,
        )
    } else {
        crate::graph::build_csr_with_named_hot_cols(
            &base.schema,
            n,
            labels,
            &combined,
            explicit_degrees,
            keep_ts.then_some(combined_ts.as_slice()),
            keep_amt.then_some(combined_amt.as_slice()),
            None,
            None,
            &combined_arc_named,
            node_named,
        )
    };
    let (hot_codes, hot_scores) = base.graph.clone_node_hot_regions();
    new_graph.set_node_hot_regions(hot_codes, hot_scores);

    // Zero-copy O(1) `Arc::clone` for mmap-backed cold sections (deep copy when heap-owned).
    let cloned_node_attrs = base.node_attrs.clone();
    let edge_attrs = if !base.edge_attrs.is_empty() && !new_edge_attrs.has_types_outside(refresh_mask) {
        let mut merged = base.edge_attrs.builder_without(refresh_mask);
        new_edge_attrs.merge_into(&mut merged);
        merged.finish()
    } else {
        new_edge_attrs.finish()
    };
    let (kb, ko, kh, kn, nb, no) = base.clone_key_and_name_regions();
    let provenance = Provenance {
        node_count: n_u32,
        edge_count: (new_graph.arc_count() / 2) as u64,
        created_at: Provenance::now_unix(),
        dataset: base.provenance.dataset.clone(),
    };

    Snapshot::from_regions(
        base.schema.clone(),
        provenance,
        new_graph,
        cloned_node_attrs,
        edge_attrs,
        kb,
        ko,
        kh,
        kn,
        nb,
        no,
        0,
    )
    .with_label_index(base.label_index().clone())
    .with_key_radix(base.clone_key_radix())
}

struct TempFileGuard {
    path: PathBuf,
}

impl TempFileGuard {
    fn sibling(dst: &Path, tag: &str) -> Self {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let name = format!(
            ".{}.{}.{}.{seq}.tmp",
            dst.file_name().and_then(|s| s.to_str()).unwrap_or("snapshot"),
            tag,
            std::process::id()
        );
        Self { path: dst.with_file_name(name) }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

struct StreamingChecksumWriter {
    w: BufWriter<File>,
    algo: ChecksumAlgo,
    crc: u32,
    fnv: u64,
    bytes: u64,
}

impl StreamingChecksumWriter {
    fn create(path: &Path, algo: ChecksumAlgo) -> io::Result<Self> {
        let file = File::create(path)?;
        Ok(Self { w: BufWriter::with_capacity(1 << 18, file), algo, crc: 0, fnv: FNV1A_64_OFFSET, bytes: 0 })
    }

    #[inline]
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        match self.algo {
            ChecksumAlgo::Crc32c => self.crc = crc32c_update(self.crc, data),
            ChecksumAlgo::Fnv1a64 => self.fnv = fnv1a_64_update(self.fnv, data),
        }
        self.w.write_all(data)?;
        self.bytes += data.len() as u64;
        Ok(())
    }

    fn finish(mut self) -> io::Result<(u64, u64)> {
        self.w.flush()?;
        let checksum = match self.algo {
            ChecksumAlgo::Crc32c => u64::from(self.crc),
            ChecksumAlgo::Fnv1a64 => self.fnv,
        };
        Ok((self.bytes, checksum))
    }
}

fn read_u32_or_u64_le<R: Read>(r: &mut R, elem_size: u32) -> io::Result<u64> {
    match elem_size {
        4 => {
            let mut b = [0u8; 4];
            r.read_exact(&mut b)?;
            Ok(u64::from(u32::from_le_bytes(b)))
        }
        8 => {
            let mut b = [0u8; 8];
            r.read_exact(&mut b)?;
            Ok(u64::from_le_bytes(b))
        }
        other => Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("unsupported offset element size {other} (expected 4 or 8)"),
        )),
    }
}

fn stream_build_key_radix_from_file(
    src_path: &Path,
    file_bytes: u64,
    key_hashes_entry: SectionEntry,
) -> io::Result<Vec<u64>> {
    if key_hashes_entry.elem_size != 8 {
        return Err(io::Error::new(ErrorKind::InvalidData, "keys.hashes element size mismatch"));
    }
    let len = key_hashes_entry
        .checked_byte_len()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "keys.hashes length overflow"))?;
    let end = key_hashes_entry
        .offset
        .checked_add(len)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "keys.hashes offset overflow"))?;
    if end > file_bytes {
        return Err(io::Error::new(ErrorKind::InvalidData, "keys.hashes extends past end of file"));
    }
    let count = key_hashes_entry.elem_len;
    if count == 0 {
        return Ok(Vec::new());
    }
    let stride = KEY_RADIX_STRIDE as u64;
    let fences = count.div_ceil(stride);
    let fences_usize = usize::try_from(fences)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "keys.radix length exceeds usize"))?;
    let mut out = Vec::with_capacity(fences_usize);
    let mut f = File::open(src_path)?;
    let mut word = [0u8; 8];
    for i in 0..fences {
        let off = key_hashes_entry.offset + i * stride * 8;
        f.seek(SeekFrom::Start(off))?;
        f.read_exact(&mut word)?;
        out.push(u64::from_le_bytes(word));
    }
    Ok(out)
}

fn stream_scan_min_explicit_weight_from_file(
    src_path: &Path,
    file_bytes: u64,
    weights_entry: SectionEntry,
) -> io::Result<f64> {
    if weights_entry.elem_len == 0 {
        return Ok(f64::INFINITY);
    }
    if weights_entry.elem_size != 4 {
        return Err(io::Error::new(ErrorKind::InvalidData, "csr.arc_weights element size mismatch"));
    }
    let byte_len = weights_entry
        .checked_byte_len()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "csr.arc_weights length overflow"))?;
    let end = weights_entry
        .offset
        .checked_add(byte_len)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "csr.arc_weights offset overflow"))?;
    if end > file_bytes {
        return Err(io::Error::new(ErrorKind::InvalidData, "csr.arc_weights extends past end of file"));
    }
    let mut f = File::open(src_path)?;
    f.seek(SeekFrom::Start(weights_entry.offset))?;
    let mut buf = vec![0u8; 1 << 18];
    let mut rem = byte_len;
    let mut min_w = f64::INFINITY;
    while rem > 0 {
        let want = usize::try_from(rem.min(buf.len() as u64)).unwrap_or(buf.len()) & !3;
        f.read_exact(&mut buf[..want])?;
        for &chunk in buf[..want].as_chunks::<4>().0 {
            let w = f32::from_le_bytes(chunk);
            if !w.is_nan() {
                if !w.is_finite() || w <= 0.0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("invalid explicit arc weight {w} in snapshot"),
                    ));
                }
                let wf = f64::from(w);
                if wf < min_w {
                    min_w = wf;
                }
            }
        }
        rem -= want as u64;
    }
    Ok(min_w)
}

fn narrow_u64_offsets_to_u32_file(
    src_u64_path: &Path,
    dst_u32_path: &Path,
    count: u64,
    algo: ChecksumAlgo,
) -> io::Result<(u64, u64)> {
    let mut r = BufReader::with_capacity(1 << 18, File::open(src_u64_path)?);
    let mut w = StreamingChecksumWriter::create(dst_u32_path, algo)?;
    let mut in_buf = vec![0u8; 1 << 18];
    let mut out_buf = Vec::with_capacity(1 << 17);
    let mut rem = count;
    while rem > 0 {
        let chunk_elems = usize::try_from(rem.min((in_buf.len() / 8) as u64)).unwrap_or(in_buf.len() / 8);
        let in_bytes = chunk_elems * 8;
        r.read_exact(&mut in_buf[..in_bytes])?;
        out_buf.clear();
        for &c in in_buf[..in_bytes].as_chunks::<8>().0 {
            let v = u64::from_le_bytes(c);
            let v32 = u32::try_from(v)
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "offset exceeds u32 during narrowing"))?;
            out_buf.extend_from_slice(&v32.to_le_bytes());
        }
        w.write_all(&out_buf)?;
        rem -= chunk_elems as u64;
    }
    w.finish()
}

/// Convert a flat `RGRAPH01` snapshot file at `src` into a StreamVByte-4 compressed-CSR
/// `RGRAPH01` snapshot at `dst` in streaming `O(max_deg)` RAM.
///
/// Copies all non-CSR sections (keys, names, attributes, hot columns, `LabelIndex`, metadata)
/// verbatim without re-hashing, emits `SectionKind::KeyRadixIndex` (when `node_count >= 1024`)
/// and `SectionKind::GraphStats` if absent, and applies the smart `CsrOff` rule (retaining
/// `CsrOff` when `total_arcs <= u32::MAX` or any per-arc column is present, and otherwise
/// omitting `CsrOff` in favor of `NodeDegree`).
///
/// # Errors
///
/// Returns an I/O error if reading `src`, validating sections, or writing `dst` fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn compress_snapshot_file(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> io::Result<()> {
    let src = src.as_ref();
    let dst = dst.as_ref();
    if let Some(parent) = dst.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let (parsed, file_bytes, schema, has_per_arc_manifest) = {
        let mut src_file = File::open(src)?;
        let (parsed, file_bytes) = read_snapshot_header_from_file(&mut src_file)?;
        let schema_entry =
            parsed.sections.iter().copied().find(|e| e.kind == SectionKind::SchemaBlob).ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("missing required snapshot section {}", SectionKind::SchemaBlob.name()),
                )
            })?;
        let schema_bytes = read_entry_bytes_from_file(&mut src_file, file_bytes, schema_entry)?;
        let schema = Schema::from_bytes(&schema_bytes)?;
        let already_compressed = (parsed.header_flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0;
        let has_builtin_per_arc = parsed.sections.iter().any(|e| {
            matches!(e.kind, SectionKind::CsrArcWeights | SectionKind::CsrArcTimestamps | SectionKind::CsrArcAmounts)
                && e.elem_len > 0
        });
        let has_per_arc_manifest = if !already_compressed
            && !has_builtin_per_arc
            && let Some(me) =
                parsed.sections.iter().copied().find(|e| e.kind == SectionKind::HotColManifest && e.elem_len > 0)
        {
            let manifest_bytes = read_entry_bytes_from_file(&mut src_file, file_bytes, me)?;
            let decoded = decode_hot_col_manifest(&manifest_bytes)?;
            decoded.iter().any(|d| d.meta.scope == HotColScope::Arc && d.meta.elem_len > 0)
        } else {
            false
        };
        (parsed, file_bytes, schema, has_per_arc_manifest)
    };
    let algo = ChecksumAlgo::from_header_flags(parsed.header_flags);
    let find = |kind: SectionKind| -> io::Result<SectionEntry> {
        parsed.sections.iter().copied().find(|e| e.kind == kind).ok_or_else(|| {
            io::Error::new(ErrorKind::InvalidData, format!("missing required snapshot section {}", kind.name()))
        })
    };
    let find_opt =
        |kind: SectionKind| -> Option<SectionEntry> { parsed.sections.iter().copied().find(|e| e.kind == kind) };
    let node_count = u64::from(parsed.provenance.node_count);

    let already_compressed = (parsed.header_flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0;
    let sorted_csr = (parsed.header_flags & COMPAT_FLAG_SORTED_CSR) != 0 || already_compressed;

    // Build optional KeyRadixIndex and GraphStats if absent from `src`.
    let built_key_radix: Vec<u64> = if find_opt(SectionKind::KeyRadixIndex).is_none_or(|e| e.elem_len == 0)
        && node_count >= KEY_RADIX_MIN_NODES as u64
    {
        if let Some(kh) = find_opt(SectionKind::KeyHashes)
            && kh.elem_len > 0
        {
            stream_build_key_radix_from_file(src, file_bytes, kh)?
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };
    let built_graph_stats: Option<[u8; GRAPH_STATS_BYTES]> =
        if find_opt(SectionKind::GraphStats).is_none_or(|e| e.elem_len == 0) {
            let min_w = match find_opt(SectionKind::CsrArcWeights) {
                Some(we) if we.elem_len > 0 => stream_scan_min_explicit_weight_from_file(src, file_bytes, we)?,
                _ => f64::INFINITY,
            };
            Some(encode_graph_stats(min_w))
        } else {
            None
        };

    if already_compressed {
        // Stream-copy all sections verbatim while appending newly built KeyRadixIndex / GraphStats.
        let mut specs: Vec<StreamingSectionSpec<'_>> = Vec::with_capacity(parsed.sections.len() + 2);
        for &sec in &parsed.sections {
            if sec.kind == SectionKind::KeyRadixIndex && !built_key_radix.is_empty() {
                continue;
            }
            if sec.kind == SectionKind::GraphStats && built_graph_stats.is_some() {
                continue;
            }
            let byte_len = sec
                .checked_byte_len()
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section byte length overflow"))?;
            specs.push(StreamingSectionSpec {
                kind: sec.kind,
                elem_size: sec.elem_size,
                elem_len: sec.elem_len,
                byte_len,
                checksum: sec.checksum,
                source: StreamingSectionSource::FileRange { path: src, offset: sec.offset, byte_len },
            });
        }
        if !built_key_radix.is_empty() {
            let bytes = as_bytes(&built_key_radix);
            specs.push(StreamingSectionSpec {
                kind: SectionKind::KeyRadixIndex,
                elem_size: 8,
                elem_len: built_key_radix.len() as u64,
                byte_len: bytes.len() as u64,
                checksum: algo.hash(bytes),
                source: StreamingSectionSource::Bytes(bytes),
            });
        }
        if let Some(ref gs) = built_graph_stats {
            specs.push(StreamingSectionSpec {
                kind: SectionKind::GraphStats,
                elem_size: 1,
                elem_len: gs.len() as u64,
                byte_len: gs.len() as u64,
                checksum: algo.hash(gs),
                source: StreamingSectionSource::Bytes(gs),
            });
        }
        let _ = write_streaming_snapshot_with_flags(dst, &parsed.provenance, parsed.header_flags, algo, &specs)?;
        return Ok(());
    }

    let off_entry = find(SectionKind::CsrOff)?;
    let adj_entry = find(SectionKind::CsrAdj)?;
    let etype_entry = find(SectionKind::CsrEtype)?;
    if adj_entry.elem_size != 4 || etype_entry.elem_size != 1 || adj_entry.elem_len != etype_entry.elem_len {
        return Err(io::Error::new(ErrorKind::InvalidData, "invalid flat CSR sections for compression"));
    }
    if off_entry.elem_len != node_count + 1 {
        return Err(io::Error::new(ErrorKind::InvalidData, "csr.off length mismatch"));
    }
    let _ = check_entry_file_bounds(off_entry, file_bytes)?;
    let _ = check_entry_file_bounds(adj_entry, file_bytes)?;
    let _ = check_entry_file_bounds(etype_entry, file_bytes)?;
    let max_et = u8::try_from(schema.edge_types.len()).unwrap_or(64);
    let total_arcs = adj_entry.elem_len;

    // Detect any per-arc column (weights, timestamps, amounts, or arc-scoped named hot cols).
    let has_per_arc = find_opt(SectionKind::CsrArcWeights).is_some_and(|e| e.elem_len > 0)
        || find_opt(SectionKind::CsrArcTimestamps).is_some_and(|e| e.elem_len > 0)
        || find_opt(SectionKind::CsrArcAmounts).is_some_and(|e| e.elem_len > 0)
        || has_per_arc_manifest;

    if !sorted_csr && has_per_arc {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "cannot compress unsorted CSR snapshot containing per-arc columns",
        ));
    }

    let keep_csr_off = u32::try_from(total_arcs).is_ok() || has_per_arc;
    let existing_degree_non_empty = find_opt(SectionKind::NodeDegree).is_some_and(|e| e.elem_len > 0);
    let need_generated_degree = !keep_csr_off && !existing_degree_non_empty && node_count > 0;

    let comp_data_guard = TempFileGuard::sibling(dst, "comp_data");
    let comp_off_u64_guard = TempFileGuard::sibling(dst, "comp_off64");
    let comp_off_u32_guard = TempFileGuard::sibling(dst, "comp_off32");
    let degree_guard = TempFileGuard::sibling(dst, "node_deg");

    let mut comp_data_w = StreamingChecksumWriter::create(comp_data_guard.path(), algo)?;
    let mut comp_off_u64_w = StreamingChecksumWriter::create(comp_off_u64_guard.path(), algo)?;
    let mut degree_w =
        if need_generated_degree { Some(StreamingChecksumWriter::create(degree_guard.path(), algo)?) } else { None };

    let mut off_r = BufReader::with_capacity(1 << 18, File::open(src)?);
    off_r.seek(SeekFrom::Start(off_entry.offset))?;
    let mut adj_r = BufReader::with_capacity(1 << 18, File::open(src)?);
    adj_r.seek(SeekFrom::Start(adj_entry.offset))?;
    let mut etype_r = BufReader::with_capacity(1 << 18, File::open(src)?);
    etype_r.seek(SeekFrom::Start(etype_entry.offset))?;

    let mut prev_arc_off = read_u32_or_u64_le(&mut off_r, off_entry.elem_size)?;
    if prev_arc_off != 0 {
        return Err(io::Error::new(ErrorKind::InvalidData, "csr.off[0] is non-zero"));
    }
    let mut comp_cursor = 0u64;
    comp_off_u64_w.write_all(&0u64.to_le_bytes())?;

    let mut adj_bytes_buf: Vec<u8> = Vec::new();
    let mut adj_row: Vec<NodeId> = Vec::new();
    let mut etype_row: Vec<u8> = Vec::new();
    let mut sort_pairs: Vec<(u8, NodeId)> = Vec::new();
    let mut encoded_row: Vec<u8> = Vec::new();
    let mut scratch = RowEncodeScratch::default();

    for _u in 0..node_count {
        let next_arc_off = read_u32_or_u64_le(&mut off_r, off_entry.elem_size)?;
        if next_arc_off < prev_arc_off || next_arc_off > total_arcs {
            return Err(io::Error::new(ErrorKind::InvalidData, "corrupted csr.off during compression"));
        }
        let deg = usize::try_from(next_arc_off - prev_arc_off)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "row degree exceeds usize during compression"))?;
        prev_arc_off = next_arc_off;

        adj_bytes_buf.resize(deg * 4, 0);
        etype_row.resize(deg, 0);
        if deg > 0 {
            adj_r.read_exact(&mut adj_bytes_buf)?;
            etype_r.read_exact(&mut etype_row)?;
        }
        adj_row.clear();
        adj_row.reserve(deg);
        for (&c, &code) in adj_bytes_buf.as_chunks::<4>().0.iter().zip(&etype_row) {
            let v = u32::from_le_bytes(c);
            if u64::from(v) >= node_count {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "out-of-bounds node id in csr.adj during compression",
                ));
            }
            if (code & csr_codec::RUN_FLAG_SKIP_TABLE) != 0 || (code & TYPE_MASK) >= max_et {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid edge type code in csr.etype during compression",
                ));
            }
            adj_row.push(v);
        }

        if !sorted_csr && deg > 1 {
            sort_pairs.clear();
            sort_pairs.extend(etype_row.iter().copied().zip(adj_row.iter().copied()));
            sort_pairs.sort_unstable();
            etype_row.clear();
            adj_row.clear();
            for &(et, v) in &sort_pairs {
                etype_row.push(et);
                adj_row.push(v);
            }
        } else if sorted_csr && deg > 1 {
            for k in 0..deg - 1 {
                if (etype_row[k], adj_row[k]) > (etype_row[k + 1], adj_row[k + 1]) {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "unsorted CSR row in snapshot marked sorted during compression",
                    ));
                }
            }
        }

        encoded_row.clear();
        csr_codec::encode_row(&etype_row, &adj_row, &mut scratch, &mut encoded_row);
        comp_data_w.write_all(&encoded_row)?;
        comp_cursor += encoded_row.len() as u64;
        comp_off_u64_w.write_all(&comp_cursor.to_le_bytes())?;
        if let Some(ref mut dw) = degree_w {
            let deg_u32 =
                u32::try_from(deg).map_err(|_| io::Error::new(ErrorKind::InvalidData, "node degree exceeds u32"))?;
            dw.write_all(&deg_u32.to_le_bytes())?;
        }
    }
    if prev_arc_off != total_arcs {
        return Err(io::Error::new(ErrorKind::InvalidData, "csr.off end does not match csr.adj length"));
    }

    let (comp_data_bytes, comp_data_cksum) = comp_data_w.finish()?;
    let (comp_off_u64_bytes, comp_off_u64_cksum) = comp_off_u64_w.finish()?;
    let generated_degree = match degree_w {
        Some(dw) => Some(dw.finish()?),
        None => None,
    };

    let (comp_off_path, comp_off_elem_size, comp_off_bytes, comp_off_cksum) = if u32::try_from(comp_data_bytes).is_ok()
    {
        let (b, c) =
            narrow_u64_offsets_to_u32_file(comp_off_u64_guard.path(), comp_off_u32_guard.path(), node_count + 1, algo)?;
        (comp_off_u32_guard.path(), 4u32, b, c)
    } else {
        (comp_off_u64_guard.path(), 8u32, comp_off_u64_bytes, comp_off_u64_cksum)
    };

    drop(off_r);
    drop(adj_r);
    drop(etype_r);

    let trim_penalty = schema.degree_penalty_alpha == 0.0;
    let empty_cksum = algo.hash(&[]);
    let mut specs: Vec<StreamingSectionSpec<'_>> = Vec::with_capacity(parsed.sections.len() + 4);
    let mut emitted_degree = false;

    for &sec in &parsed.sections {
        match sec.kind {
            SectionKind::CsrAdj => {
                specs.push(StreamingSectionSpec {
                    kind: SectionKind::CsrCompOff,
                    elem_size: comp_off_elem_size,
                    elem_len: node_count + 1,
                    byte_len: comp_off_bytes,
                    checksum: comp_off_cksum,
                    source: StreamingSectionSource::TempFile(comp_off_path),
                });
                specs.push(StreamingSectionSpec {
                    kind: SectionKind::CsrCompData,
                    elem_size: 1,
                    elem_len: comp_data_bytes,
                    byte_len: comp_data_bytes,
                    checksum: comp_data_cksum,
                    source: StreamingSectionSource::TempFile(comp_data_guard.path()),
                });
            }
            SectionKind::CsrEtype => {}
            SectionKind::CsrOff if !keep_csr_off => {}
            SectionKind::NodeDegree if let Some((deg_bytes, deg_cksum)) = generated_degree => {
                specs.push(StreamingSectionSpec {
                    kind: SectionKind::NodeDegree,
                    elem_size: 4,
                    elem_len: node_count,
                    byte_len: deg_bytes,
                    checksum: deg_cksum,
                    source: StreamingSectionSource::TempFile(degree_guard.path()),
                });
                emitted_degree = true;
            }
            SectionKind::NodePenalty if trim_penalty => {
                specs.push(StreamingSectionSpec {
                    kind: SectionKind::NodePenalty,
                    elem_size: 4,
                    elem_len: 0,
                    byte_len: 0,
                    checksum: empty_cksum,
                    source: StreamingSectionSource::Bytes(&[]),
                });
            }
            SectionKind::KeyRadixIndex if !built_key_radix.is_empty() => {}
            SectionKind::GraphStats if built_graph_stats.is_some() => {}
            _ => {
                let byte_len = sec
                    .checked_byte_len()
                    .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section byte length overflow"))?;
                specs.push(StreamingSectionSpec {
                    kind: sec.kind,
                    elem_size: sec.elem_size,
                    elem_len: sec.elem_len,
                    byte_len,
                    checksum: sec.checksum,
                    source: StreamingSectionSource::FileRange { path: src, offset: sec.offset, byte_len },
                });
            }
        }
    }
    if let Some((deg_bytes, deg_cksum)) = generated_degree
        && !emitted_degree
    {
        specs.push(StreamingSectionSpec {
            kind: SectionKind::NodeDegree,
            elem_size: 4,
            elem_len: node_count,
            byte_len: deg_bytes,
            checksum: deg_cksum,
            source: StreamingSectionSource::TempFile(degree_guard.path()),
        });
    }
    if !built_key_radix.is_empty() {
        let bytes = as_bytes(&built_key_radix);
        specs.push(StreamingSectionSpec {
            kind: SectionKind::KeyRadixIndex,
            elem_size: 8,
            elem_len: built_key_radix.len() as u64,
            byte_len: bytes.len() as u64,
            checksum: algo.hash(bytes),
            source: StreamingSectionSource::Bytes(bytes),
        });
    }
    if let Some(ref gs) = built_graph_stats {
        specs.push(StreamingSectionSpec {
            kind: SectionKind::GraphStats,
            elem_size: 1,
            elem_len: gs.len() as u64,
            byte_len: gs.len() as u64,
            checksum: algo.hash(gs),
            source: StreamingSectionSource::Bytes(gs),
        });
    }

    let out_flags = parsed.header_flags | COMPAT_FLAG_SORTED_CSR | INCOMPAT_FLAG_COMPRESSED_CSR;
    let _ = write_streaming_snapshot_with_flags(dst, &parsed.provenance, out_flags, algo, &specs)?;
    Ok(())
}

/// Convert a compressed-CSR `RGRAPH01` snapshot file at `src` back into a standard flat-CSR
/// `RGRAPH01` snapshot at `dst` in streaming `O(max_deg)` RAM.
///
/// Copies all non-CSR sections verbatim without re-hashing, emits `SectionKind::KeyRadixIndex`
/// (when `node_count >= 1024`) and `SectionKind::GraphStats` if absent, and clears
/// [`INCOMPAT_FLAG_COMPRESSED_CSR`].
///
/// # Errors
///
/// Returns an I/O error if reading `src`, validating/decoding compressed rows, or writing `dst` fails.
#[expect(clippy::too_many_lines, reason = "multi-step routine kept inline for sequential readability and performance")]
pub fn decompress_snapshot_file(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> io::Result<()> {
    let src = src.as_ref();
    let dst = dst.as_ref();
    if let Some(parent) = dst.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let (parsed, file_bytes, schema) = {
        let mut src_file = File::open(src)?;
        let (parsed, file_bytes) = read_snapshot_header_from_file(&mut src_file)?;
        let schema_entry =
            parsed.sections.iter().copied().find(|e| e.kind == SectionKind::SchemaBlob).ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("missing required snapshot section {}", SectionKind::SchemaBlob.name()),
                )
            })?;
        let schema_bytes = read_entry_bytes_from_file(&mut src_file, file_bytes, schema_entry)?;
        let schema = Schema::from_bytes(&schema_bytes)?;
        (parsed, file_bytes, schema)
    };
    let algo = ChecksumAlgo::from_header_flags(parsed.header_flags);
    let find = |kind: SectionKind| -> io::Result<SectionEntry> {
        parsed.sections.iter().copied().find(|e| e.kind == kind).ok_or_else(|| {
            io::Error::new(ErrorKind::InvalidData, format!("missing required snapshot section {}", kind.name()))
        })
    };
    let find_opt =
        |kind: SectionKind| -> Option<SectionEntry> { parsed.sections.iter().copied().find(|e| e.kind == kind) };
    let max_et = u8::try_from(schema.edge_types.len()).unwrap_or(64);
    let node_count = u64::from(parsed.provenance.node_count);

    let built_key_radix: Vec<u64> = if find_opt(SectionKind::KeyRadixIndex).is_none_or(|e| e.elem_len == 0)
        && node_count >= KEY_RADIX_MIN_NODES as u64
    {
        if let Some(kh) = find_opt(SectionKind::KeyHashes)
            && kh.elem_len > 0
        {
            stream_build_key_radix_from_file(src, file_bytes, kh)?
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };
    let built_graph_stats: Option<[u8; GRAPH_STATS_BYTES]> =
        if find_opt(SectionKind::GraphStats).is_none_or(|e| e.elem_len == 0) {
            let min_w = match find_opt(SectionKind::CsrArcWeights) {
                Some(we) if we.elem_len > 0 => stream_scan_min_explicit_weight_from_file(src, file_bytes, we)?,
                _ => f64::INFINITY,
            };
            Some(encode_graph_stats(min_w))
        } else {
            None
        };

    let is_compressed = (parsed.header_flags & INCOMPAT_FLAG_COMPRESSED_CSR) != 0;
    if !is_compressed {
        let mut specs: Vec<StreamingSectionSpec<'_>> = Vec::with_capacity(parsed.sections.len() + 2);
        for &sec in &parsed.sections {
            if sec.kind == SectionKind::KeyRadixIndex && !built_key_radix.is_empty() {
                continue;
            }
            if sec.kind == SectionKind::GraphStats && built_graph_stats.is_some() {
                continue;
            }
            let byte_len = sec
                .checked_byte_len()
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section byte length overflow"))?;
            specs.push(StreamingSectionSpec {
                kind: sec.kind,
                elem_size: sec.elem_size,
                elem_len: sec.elem_len,
                byte_len,
                checksum: sec.checksum,
                source: StreamingSectionSource::FileRange { path: src, offset: sec.offset, byte_len },
            });
        }
        if !built_key_radix.is_empty() {
            let bytes = as_bytes(&built_key_radix);
            specs.push(StreamingSectionSpec {
                kind: SectionKind::KeyRadixIndex,
                elem_size: 8,
                elem_len: built_key_radix.len() as u64,
                byte_len: bytes.len() as u64,
                checksum: algo.hash(bytes),
                source: StreamingSectionSource::Bytes(bytes),
            });
        }
        if let Some(ref gs) = built_graph_stats {
            specs.push(StreamingSectionSpec {
                kind: SectionKind::GraphStats,
                elem_size: 1,
                elem_len: gs.len() as u64,
                byte_len: gs.len() as u64,
                checksum: algo.hash(gs),
                source: StreamingSectionSource::Bytes(gs),
            });
        }
        let _ = write_streaming_snapshot_with_flags(dst, &parsed.provenance, parsed.header_flags, algo, &specs)?;
        return Ok(());
    }

    let comp_off_entry = find(SectionKind::CsrCompOff)?;
    let comp_data_entry = find(SectionKind::CsrCompData)?;
    if comp_data_entry.elem_size != 1 || comp_off_entry.elem_len != node_count + 1 {
        return Err(io::Error::new(ErrorKind::InvalidData, "invalid compressed CSR sections for decompression"));
    }
    let _ = check_entry_file_bounds(comp_off_entry, file_bytes)?;
    let _ = check_entry_file_bounds(comp_data_entry, file_bytes)?;
    let src_arc_off_entry = match find_opt(SectionKind::CsrOff) {
        Some(e) if e.elem_len > 0 => {
            if e.elem_len != node_count + 1 {
                return Err(io::Error::new(ErrorKind::InvalidData, "csr.off length mismatch during decompression"));
            }
            let _ = check_entry_file_bounds(e, file_bytes)?;
            Some(e)
        }
        _ => None,
    };
    let comp_data_total = comp_data_entry.elem_len;

    let off_u64_guard = TempFileGuard::sibling(dst, "flat_off64");
    let off_u32_guard = TempFileGuard::sibling(dst, "flat_off32");
    let adj_guard = TempFileGuard::sibling(dst, "flat_adj");
    let etype_guard = TempFileGuard::sibling(dst, "flat_etype");

    let mut off_u64_w = StreamingChecksumWriter::create(off_u64_guard.path(), algo)?;
    let mut adj_w = StreamingChecksumWriter::create(adj_guard.path(), algo)?;
    let mut etype_w = StreamingChecksumWriter::create(etype_guard.path(), algo)?;

    let mut comp_off_r = BufReader::with_capacity(1 << 18, File::open(src)?);
    comp_off_r.seek(SeekFrom::Start(comp_off_entry.offset))?;
    let mut comp_data_r = BufReader::with_capacity(1 << 18, File::open(src)?);
    comp_data_r.seek(SeekFrom::Start(comp_data_entry.offset))?;
    let mut src_arc_off_r = match src_arc_off_entry {
        Some(e) => {
            let mut r = BufReader::with_capacity(1 << 18, File::open(src)?);
            r.seek(SeekFrom::Start(e.offset))?;
            let first = read_u32_or_u64_le(&mut r, e.elem_size)?;
            if first != 0 {
                return Err(io::Error::new(ErrorKind::InvalidData, "csr.off[0] is non-zero during decompression"));
            }
            Some((r, e.elem_size, 0u64))
        }
        None => None,
    };

    let mut prev_byte_off = read_u32_or_u64_le(&mut comp_off_r, comp_off_entry.elem_size)?;
    if prev_byte_off != 0 {
        return Err(io::Error::new(ErrorKind::InvalidData, "csr.comp_off[0] is non-zero"));
    }
    let mut arc_cursor = 0u64;
    off_u64_w.write_all(&0u64.to_le_bytes())?;

    let mut row_buf: Vec<u8> = Vec::new();
    let mut adj_batch_bytes: Vec<u8> = Vec::with_capacity(csr_codec::DECODE_BATCH * 4);
    let mut etype_batch: [u8; csr_codec::DECODE_BATCH] = [0u8; csr_codec::DECODE_BATCH];

    for _u in 0..node_count {
        let next_byte_off = read_u32_or_u64_le(&mut comp_off_r, comp_off_entry.elem_size)?;
        if next_byte_off < prev_byte_off || next_byte_off > comp_data_total {
            return Err(io::Error::new(ErrorKind::InvalidData, "corrupted csr.comp_off during decompression"));
        }
        let expected_row = match src_arc_off_r {
            Some((ref mut r, es, ref mut prev_ao)) => {
                let next_ao = read_u32_or_u64_le(r, es)?;
                if next_ao < *prev_ao {
                    return Err(io::Error::new(ErrorKind::InvalidData, "non-monotonic csr.off during decompression"));
                }
                let deg = usize::try_from(next_ao - *prev_ao)
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "row degree exceeds usize"))?;
                *prev_ao = next_ao;
                Some(deg)
            }
            None => None,
        };
        let row_len_bytes = usize::try_from(next_byte_off - prev_byte_off)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "compressed row byte length exceeds usize"))?;
        prev_byte_off = next_byte_off;

        row_buf.resize(row_len_bytes, 0);
        if row_len_bytes > 0 {
            comp_data_r.read_exact(&mut row_buf)?;
        }
        let node_count_usize = usize::try_from(node_count)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "node_count exceeds usize"))?;
        let validated_arcs = csr_codec::validate_row(&row_buf, node_count_usize, max_et, expected_row)?;
        let mut decoded_arcs = 0usize;
        let mut io_err: Option<io::Error> = None;

        for run in RowRuns::new(&row_buf) {
            etype_batch.fill(run.code);
            csr_codec::decode_run_batches(run.delta_payload, run.run_len, |batch, _| {
                adj_batch_bytes.clear();
                for &v in batch {
                    adj_batch_bytes.extend_from_slice(&v.to_le_bytes());
                }
                if let Err(e) = adj_w.write_all(&adj_batch_bytes) {
                    io_err = Some(e);
                    return false;
                }
                if let Err(e) = etype_w.write_all(&etype_batch[..batch.len()]) {
                    io_err = Some(e);
                    return false;
                }
                decoded_arcs += batch.len();
                true
            });
            if let Some(e) = io_err {
                return Err(e);
            }
        }
        if decoded_arcs != validated_arcs {
            return Err(io::Error::new(ErrorKind::InvalidData, "compressed CSR row decode count mismatch"));
        }
        arc_cursor += decoded_arcs as u64;
        off_u64_w.write_all(&arc_cursor.to_le_bytes())?;
    }
    if prev_byte_off != comp_data_total {
        return Err(io::Error::new(ErrorKind::InvalidData, "csr.comp_off end does not match csr.comp_data length"));
    }
    for kind in [SectionKind::CsrArcWeights, SectionKind::CsrArcTimestamps, SectionKind::CsrArcAmounts] {
        if let Some(e) = find_opt(kind)
            && e.elem_len > 0
            && e.elem_len != arc_cursor
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("{} length {} does not match decompressed arc count {arc_cursor}", kind.name(), e.elem_len),
            ));
        }
    }
    drop(src_arc_off_r);

    let (off_u64_bytes, off_u64_cksum) = off_u64_w.finish()?;
    let (adj_bytes, adj_cksum) = adj_w.finish()?;
    let (etype_bytes, etype_cksum) = etype_w.finish()?;

    let (off_path, off_elem_size, off_bytes, off_cksum) = if u32::try_from(arc_cursor).is_ok() {
        let (b, c) = narrow_u64_offsets_to_u32_file(off_u64_guard.path(), off_u32_guard.path(), node_count + 1, algo)?;
        (off_u32_guard.path(), 4u32, b, c)
    } else {
        (off_u64_guard.path(), 8u32, off_u64_bytes, off_u64_cksum)
    };

    drop(comp_off_r);
    drop(comp_data_r);

    let empty_cksum = algo.hash(&[]);
    let mut specs: Vec<StreamingSectionSpec<'_>> = Vec::with_capacity(parsed.sections.len() + 6);
    let mut has_arc_weights = false;
    let mut has_node_degree = false;
    let mut has_node_penalty = false;

    for &sec in &parsed.sections {
        match sec.kind {
            SectionKind::CsrCompOff => {
                specs.push(StreamingSectionSpec {
                    kind: SectionKind::CsrOff,
                    elem_size: off_elem_size,
                    elem_len: node_count + 1,
                    byte_len: off_bytes,
                    checksum: off_cksum,
                    source: StreamingSectionSource::TempFile(off_path),
                });
                specs.push(StreamingSectionSpec {
                    kind: SectionKind::CsrAdj,
                    elem_size: 4,
                    elem_len: arc_cursor,
                    byte_len: adj_bytes,
                    checksum: adj_cksum,
                    source: StreamingSectionSource::TempFile(adj_guard.path()),
                });
                specs.push(StreamingSectionSpec {
                    kind: SectionKind::CsrEtype,
                    elem_size: 1,
                    elem_len: arc_cursor,
                    byte_len: etype_bytes,
                    checksum: etype_cksum,
                    source: StreamingSectionSource::TempFile(etype_guard.path()),
                });
            }
            SectionKind::CsrCompData | SectionKind::CsrOff => {}
            SectionKind::KeyRadixIndex if !built_key_radix.is_empty() => {}
            SectionKind::GraphStats if built_graph_stats.is_some() => {}
            _ => {
                match sec.kind {
                    SectionKind::CsrArcWeights => has_arc_weights = true,
                    SectionKind::NodeDegree => has_node_degree = true,
                    SectionKind::NodePenalty => has_node_penalty = true,
                    _ => {}
                }
                let byte_len = sec
                    .checked_byte_len()
                    .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "section byte length overflow"))?;
                specs.push(StreamingSectionSpec {
                    kind: sec.kind,
                    elem_size: sec.elem_size,
                    elem_len: sec.elem_len,
                    byte_len,
                    checksum: sec.checksum,
                    source: StreamingSectionSource::FileRange { path: src, offset: sec.offset, byte_len },
                });
            }
        }
    }

    if !has_arc_weights {
        specs.push(StreamingSectionSpec {
            kind: SectionKind::CsrArcWeights,
            elem_size: 4,
            elem_len: 0,
            byte_len: 0,
            checksum: empty_cksum,
            source: StreamingSectionSource::Bytes(&[]),
        });
    }
    if !has_node_degree {
        specs.push(StreamingSectionSpec {
            kind: SectionKind::NodeDegree,
            elem_size: 4,
            elem_len: 0,
            byte_len: 0,
            checksum: empty_cksum,
            source: StreamingSectionSource::Bytes(&[]),
        });
    }
    if !has_node_penalty {
        specs.push(StreamingSectionSpec {
            kind: SectionKind::NodePenalty,
            elem_size: 4,
            elem_len: 0,
            byte_len: 0,
            checksum: empty_cksum,
            source: StreamingSectionSource::Bytes(&[]),
        });
    }
    if !built_key_radix.is_empty() {
        let bytes = as_bytes(&built_key_radix);
        specs.push(StreamingSectionSpec {
            kind: SectionKind::KeyRadixIndex,
            elem_size: 8,
            elem_len: built_key_radix.len() as u64,
            byte_len: bytes.len() as u64,
            checksum: algo.hash(bytes),
            source: StreamingSectionSource::Bytes(bytes),
        });
    }
    if let Some(ref gs) = built_graph_stats {
        specs.push(StreamingSectionSpec {
            kind: SectionKind::GraphStats,
            elem_size: 1,
            elem_len: gs.len() as u64,
            byte_len: gs.len() as u64,
            checksum: algo.hash(gs),
            source: StreamingSectionSource::Bytes(gs),
        });
    }

    let out_flags = (parsed.header_flags & !INCOMPAT_FLAG_COMPRESSED_CSR) | COMPAT_FLAG_SORTED_CSR;
    let _ = write_streaming_snapshot_with_flags(dst, &parsed.provenance, out_flags, algo, &specs)?;
    Ok(())
}
