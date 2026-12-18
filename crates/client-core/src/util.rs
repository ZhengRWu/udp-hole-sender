use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use punch_proto::signal::{ROOM_ALPHABET, ROOM_CODE_LEN};

pub fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Human readable byte count used in log lines and transfer messages.
pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// Random 6-character room code (32-letter alphabet -> unbiased 5 bits/char).
pub fn generate_room_code() -> String {
    let mut out = String::with_capacity(ROOM_CODE_LEN);
    for _ in 0..ROOM_CODE_LEN {
        let idx = (rand::random::<u32>() % ROOM_ALPHABET.len() as u32) as usize;
        out.push(ROOM_ALPHABET[idx] as char);
    }
    out
}

/// Hash a file with BLAKE3. Returns lower-case hex.
///
/// Large files are memory-mapped and hashed in parallel across CPU cores with
/// `rayon` (`update_mmap_rayon`); tiny files and files that cannot be mapped
/// automatically fall back to the single-threaded read path inside BLAKE3.
pub fn hash_file(path: &Path) -> io::Result<String> {
    let mut hasher = blake3::Hasher::new();
    hasher.update_mmap_rayon(path)?;
    Ok(hasher.finalize().to_hex().to_string())
}

/// Block size used when streaming a file through BLAKE3. Large enough for
/// `update_rayon` to spread the work over every core, small enough to keep the
/// working set inside the CPU cache hierarchy.
const HASH_BLOCK: usize = 4 * 1024 * 1024;

/// Length of a raw BLAKE3 digest.
pub const DIGEST_LEN: usize = 32;

/// Lower-case hex of a raw digest.
pub fn digest_to_hex(digest: &[u8; DIGEST_LEN]) -> String {
    let mut out = String::with_capacity(DIGEST_LEN * 2);
    for b in digest {
        out.push(char::from_digit((b >> 4) as u32, 16).unwrap());
        out.push(char::from_digit((b & 0x0f) as u32, 16).unwrap());
    }
    out
}

/// Parse a 64-character hex digest (either case).
pub fn digest_from_hex(hex: &str) -> Option<[u8; DIGEST_LEN]> {
    if hex.len() != DIGEST_LEN * 2 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; DIGEST_LEN];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

/// Everything the sender publishes about a file's contents.
///
/// `whole_hex` keeps the legacy whole-file BLAKE3 so peers that do not
/// understand segments can still verify the file. `segments` + `root_hex` are
/// the incremental variant: the receiver hashes each segment as soon as it is
/// complete and compares it against the digest pulled from the sender, so a
/// corrupted region is found (and repaired) while the rest is still in flight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileDigest {
    pub whole_hex: String,
    pub segment_chunks: u32,
    pub segment_count: u32,
    pub segments: Vec<[u8; DIGEST_LEN]>,
    pub root_hex: String,
}

impl FileDigest {
    /// Digest of segment `index`, if it exists.
    pub fn segment_hex(&self, index: u32) -> Option<String> {
        self.segments.get(index as usize).map(digest_to_hex)
    }
}

/// Hash the whole file *and* every segment in a single sequential pass.
///
/// The file is read exactly once; each block feeds both the whole-file hasher
/// and the hasher of the segment it belongs to. Both use `update_rayon`, so
/// the multi-core speed of `update_mmap_rayon` is kept — only the "read the
/// file twice" part is gone.
pub fn digest_file(path: &Path, chunk_size: u32, segment_chunks: u32) -> io::Result<FileDigest> {
    if chunk_size == 0 || segment_chunks == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "chunk size and segment size must be non-zero",
        ));
    }
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    let segment_bytes = chunk_size as u64 * segment_chunks as u64;

    let mut whole = blake3::Hasher::new();
    let mut segments: Vec<[u8; DIGEST_LEN]> = Vec::new();
    let mut buf = vec![0u8; HASH_BLOCK.min(segment_bytes.max(1) as usize)];

    let mut offset = 0u64;
    while offset < size {
        let segment_len = (size - offset).min(segment_bytes);
        let mut segment = blake3::Hasher::new();
        let mut remaining = segment_len;
        while remaining > 0 {
            let n = remaining.min(buf.len() as u64) as usize;
            file.read_exact(&mut buf[..n])?;
            segment.update_rayon(&buf[..n]);
            whole.update_rayon(&buf[..n]);
            remaining -= n as u64;
        }
        segments.push(*segment.finalize().as_bytes());
        offset += segment_len;
    }

    let root = merkle_root(&segments);
    Ok(FileDigest {
        whole_hex: whole.finalize().to_hex().to_string(),
        segment_chunks,
        segment_count: segments.len() as u32,
        segments,
        root_hex: digest_to_hex(&root),
    })
}

/// Hash the byte range `[offset, offset + len)` of a file.
///
/// Used by the receiver to verify one segment by reading back exactly what was
/// written to disk. The range is at most one segment (~1.18 MB) and was just
/// written, so it is served from the page cache instead of costing a full
/// second pass over the file.
pub fn hash_file_range(path: &Path, offset: u64, len: u64) -> io::Result<[u8; DIGEST_LEN]> {
    let file = File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; HASH_BLOCK.min(len.max(1) as usize)];
    let mut done = 0u64;
    while done < len {
        let n = (len - done).min(buf.len() as u64) as usize;
        read_exact_at(&file, offset + done, &mut buf[..n])?;
        hasher.update_rayon(&buf[..n]);
        done += n as u64;
    }
    Ok(*hasher.finalize().as_bytes())
}

/// Binary Merkle root over the segment digests.
///
/// Inner nodes hash `0x01 || left || right`; an odd node is promoted to the
/// next level unchanged. The prefix keeps an inner node from being confused
/// with a leaf (a leaf is a plain BLAKE3 of file bytes). An empty segment list
/// (empty file) hashes to the BLAKE3 of the empty input.
pub fn merkle_root(leaves: &[[u8; DIGEST_LEN]]) -> [u8; DIGEST_LEN] {
    if leaves.is_empty() {
        return *blake3::hash(b"").as_bytes();
    }
    let mut level: Vec<[u8; DIGEST_LEN]> = leaves.to_vec();
    while level.len() > 1 {
        let mut next = Vec::with_capacity(level.len().div_ceil(2));
        for pair in level.chunks(2) {
            if pair.len() == 2 {
                let mut hasher = blake3::Hasher::new();
                hasher.update(&[0x01]);
                hasher.update(&pair[0]);
                hasher.update(&pair[1]);
                next.push(*hasher.finalize().as_bytes());
            } else {
                next.push(pair[0]);
            }
        }
        level = next;
    }
    level[0]
}

/// Cache of file digests keyed by path.
///
/// Hashing a multi-gigabyte file takes minutes, so the result is remembered:
/// a reconnect (or a repeated send of the same file) then reuses it instead
/// of re-reading the whole file from disk. The entry is invalidated when the
/// file's size or modification time changes, so editing a file is picked up.
#[derive(Clone, Default)]
pub struct HashCache {
    inner: Arc<Mutex<HashMap<PathBuf, CachedDigest>>>,
}

#[derive(Clone)]
struct CachedDigest {
    size: u64,
    mtime: Option<SystemTime>,
    digest: FileDigest,
}

impl HashCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Look up a cached digest, ignoring the entry when the file changed or
    /// when it was computed for a different segment layout.
    pub fn get(&self, path: &Path, segment_chunks: u32) -> Option<FileDigest> {
        let meta = fs::metadata(path).ok()?;
        let mtime = meta.modified().ok();
        let map = self.inner.lock().ok()?;
        let entry = map.get(path)?;
        if entry.size != meta.len()
            || entry.mtime != mtime
            || entry.digest.segment_chunks != segment_chunks
        {
            return None;
        }
        Some(entry.digest.clone())
    }

    /// Remember the digest of `path`.
    pub fn put(&self, path: &Path, digest: FileDigest) {
        let Ok(meta) = fs::metadata(path) else { return };
        let entry = CachedDigest {
            size: meta.len(),
            mtime: meta.modified().ok(),
            digest,
        };
        if let Ok(mut map) = self.inner.lock() {
            map.insert(path.to_path_buf(), entry);
        }
    }

    /// Number of cached digests.
    pub fn len(&self) -> usize {
        self.inner.lock().map(|m| m.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Digest a file, reusing a cached result when the file is unchanged.
pub fn digest_file_cached(
    path: &Path,
    cache: &HashCache,
    chunk_size: u32,
    segment_chunks: u32,
) -> io::Result<FileDigest> {
    if let Some(digest) = cache.get(path, segment_chunks) {
        return Ok(digest);
    }
    let digest = digest_file(path, chunk_size, segment_chunks)?;
    cache.put(path, digest.clone());
    Ok(digest)
}

/// Make an untrusted remote filename safe for the local filesystem.
pub fn sanitize_file_name(raw: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(raw)
        .trim()
        .trim_end_matches(['.', ' ']);
    let mut cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*') {
                '_'
            } else {
                c
            }
        })
        .collect();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        cleaned = "received.bin".to_string();
    }
    // Keep the extension when truncating very long names.
    if cleaned.chars().count() > 150 {
        let path = Path::new(&cleaned);
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| format!(".{}", e.chars().take(16).collect::<String>()))
            .unwrap_or_default();
        let stem_budget = 150usize.saturating_sub(ext.chars().count());
        let stem: String = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("received")
            .chars()
            .take(stem_budget)
            .collect();
        cleaned = format!("{stem}{ext}");
    }
    cleaned
}

/// Pick a non-existing path in `dir`, appending ` (1)`, ` (2)`, ... if needed.
/// The directory is created if missing.
pub fn unique_save_path(dir: &Path, file_name: &str) -> io::Result<PathBuf> {
    fs::create_dir_all(dir)?;
    let name = sanitize_file_name(file_name);
    let first = dir.join(&name);
    if !first.exists() {
        return Ok(first);
    }
    let path = Path::new(&name);
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("received")
        .to_string();
    let ext = path.extension().and_then(|s| s.to_str()).map(|s| s.to_string());
    for i in 1..10_000u32 {
        let candidate_name = match &ext {
            Some(ext) => format!("{stem} ({i}).{ext}"),
            None => format!("{stem} ({i})"),
        };
        let candidate = dir.join(candidate_name);
        if !candidate.exists() {
            return Ok(candidate);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "too many files with the same name",
    ))
}

// ---------------------------------------------------------------------------
// Positional file I/O (works with pre-sized files and out-of-order chunks)
// ---------------------------------------------------------------------------

#[cfg(windows)]
pub fn read_exact_at(file: &File, mut offset: u64, mut buf: &mut [u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short read"));
        }
        offset += n as u64;
        buf = &mut buf[n..];
    }
    Ok(())
}

#[cfg(unix)]
pub fn read_exact_at(file: &File, mut offset: u64, mut buf: &mut [u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = file.read_at(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short read"));
        }
        offset += n as u64;
        buf = &mut buf[n..];
    }
    Ok(())
}

#[cfg(windows)]
pub fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_write(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short write"));
        }
        offset += n as u64;
        buf = &buf[n..];
    }
    Ok(())
}

#[cfg(unix)]
pub fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = file.write_at(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short write"));
        }
        offset += n as u64;
        buf = &buf[n..];
    }
    Ok(())
}

/// Byte length of chunk `seq` for a file of `total_size` with `chunk_size`.
pub fn chunk_len(total_size: u64, chunk_size: u32, seq: u32) -> u32 {
    let start = seq as u64 * chunk_size as u64;
    if start >= total_size {
        0
    } else {
        ((total_size - start).min(chunk_size as u64)) as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_paths_and_reserved_chars() {
        assert_eq!(sanitize_file_name("../../etc/passwd"), "passwd");
        assert_eq!(sanitize_file_name(r"C:\Users\x\report.pdf"), "report.pdf");
        assert_eq!(sanitize_file_name("a<b>c:d?.txt"), "a_b_c_d_.txt");
        assert_eq!(sanitize_file_name(".."), "received.bin");
        assert_eq!(sanitize_file_name("  .  "), "received.bin");
    }

    #[test]
    fn unique_names_do_not_overwrite() {
        let dir = std::env::temp_dir().join(format!("punch-core-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let a = unique_save_path(&dir, "报告.txt").unwrap();
        fs::write(&a, b"1").unwrap();
        let b = unique_save_path(&dir, "报告.txt").unwrap();
        assert_ne!(a, b);
        assert!(b.ends_with("报告 (1).txt"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn room_codes_are_valid() {
        for _ in 0..50 {
            let c = generate_room_code();
            assert!(punch_proto::is_valid_room_code(&c), "{c}");
        }
    }

    #[test]
    fn hash_file_matches_blake3_for_small_and_large_files() {
        let dir = std::env::temp_dir().join(format!("punch-hash-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // Small file: below BLAKE3's mmap threshold (read path).
        let small = dir.join("small.bin");
        fs::write(&small, b"hello blake3").unwrap();
        assert_eq!(
            hash_file(&small).unwrap(),
            blake3::hash(b"hello blake3").to_hex().to_string()
        );

        // Empty file.
        let empty = dir.join("empty.bin");
        fs::write(&empty, b"").unwrap();
        assert_eq!(
            hash_file(&empty).unwrap(),
            blake3::hash(b"").to_hex().to_string()
        );

        // Several megabytes: exercises mmap + rayon parallel hashing.
        let large = dir.join("large.bin");
        let data: Vec<u8> = (0..6_000_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
            .collect();
        fs::write(&large, &data).unwrap();
        assert_eq!(
            hash_file(&large).unwrap(),
            blake3::hash(&data).to_hex().to_string()
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn digest_file_matches_whole_file_hash_and_per_segment_hashes() {
        let dir = std::env::temp_dir().join(format!("punch-digest-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // 5 MB with a 1 MB segment layout: several full segments plus a tail.
        let data: Vec<u8> = (0..5_000_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
            .collect();
        let path = dir.join("seg.bin");
        fs::write(&path, &data).unwrap();

        let chunk_size = 1150u32;
        let segment_chunks = 913u32; // ≈ 1.05 MB per segment
        let digest = digest_file(&path, chunk_size, segment_chunks).unwrap();

        assert_eq!(digest.whole_hex, blake3::hash(&data).to_hex().to_string());
        let segment_bytes = chunk_size as usize * segment_chunks as usize;
        assert_eq!(
            digest.segment_count as usize,
            data.len().div_ceil(segment_bytes)
        );
        for (i, seg) in digest.segments.iter().enumerate() {
            let start = i * segment_bytes;
            let end = (start + segment_bytes).min(data.len());
            assert_eq!(
                *seg,
                *blake3::hash(&data[start..end]).as_bytes(),
                "segment {i} digest mismatch"
            );
            // Reading the same range back from disk must agree.
            assert_eq!(
                hash_file_range(&path, start as u64, (end - start) as u64).unwrap(),
                *seg
            );
        }
        assert_eq!(digest.root_hex, digest_to_hex(&merkle_root(&digest.segments)));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn digest_of_empty_file_has_no_segments() {
        let dir = std::env::temp_dir().join(format!("punch-digest-empty-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("empty.bin");
        fs::write(&path, b"").unwrap();

        let digest = digest_file(&path, 1150, 1024).unwrap();
        assert_eq!(digest.segment_count, 0);
        assert!(digest.segments.is_empty());
        assert_eq!(digest.whole_hex, blake3::hash(b"").to_hex().to_string());
        assert_eq!(digest.root_hex, digest_to_hex(&merkle_root(&[])));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn digest_hex_roundtrip_and_rejects_garbage() {
        let raw = *blake3::hash(b"x").as_bytes();
        let hex = digest_to_hex(&raw);
        assert_eq!(digest_from_hex(&hex), Some(raw));
        assert_eq!(digest_from_hex(&hex.to_uppercase()), Some(raw));
        assert!(digest_from_hex("abc").is_none());
        assert!(digest_from_hex(&"z".repeat(64)).is_none());
    }

    #[test]
    fn merkle_root_is_order_sensitive_and_stable() {
        let a = *blake3::hash(b"a").as_bytes();
        let b = *blake3::hash(b"b").as_bytes();
        let c = *blake3::hash(b"c").as_bytes();

        assert_eq!(merkle_root(&[a]), a, "a single leaf is its own root");
        assert_eq!(merkle_root(&[a, b]), merkle_root(&[a, b]));
        assert_ne!(merkle_root(&[a, b]), merkle_root(&[b, a]));
        // Odd node is promoted, so 3 leaves differ from 4.
        assert_ne!(merkle_root(&[a, b, c]), merkle_root(&[a, b, c, c]));
    }
}
