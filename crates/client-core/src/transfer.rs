//! Transfer bookkeeping: outgoing file chunks, incoming reassembly, sliding
//! window state and progress sampling. No networking lives here.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::time::Instant;

use punch_proto::{ControlMsg, WINDOW_SIZE};

use crate::util::{
    DIGEST_LEN, FileDigest, chunk_len, hash_file, hash_file_range, read_exact_at,
    unique_save_path, write_all_at,
};

/// Sender-side state for one file.
pub(crate) struct Outgoing {
    pub transfer_id: u64,
    pub file: File,
    /// Path the file was opened from; kept so an interrupted transfer can be
    /// resumed after a signaling reconnect.
    pub path: PathBuf,
    pub name: String,
    pub size: u64,
    pub chunk_size: u32,
    pub total_chunks: u32,
    pub hash_hex: String,
    /// Chunks per verification segment announced to the receiver.
    pub segment_chunks: u32,
    pub segment_count: u32,
    pub segment_root_hex: String,
    /// Per-segment BLAKE3 digests, served on demand to the receiver.
    pub segment_digests: Vec<[u8; DIGEST_LEN]>,
    /// 1-based index of this file in the send batch.
    pub batch_index: u32,
    /// Total files in the send batch.
    pub batch_total: u32,
    pub stage: SendStage,
}

pub(crate) enum SendStage {
    /// File hashed and stored; waiting for a peer and a connected path.
    AwaitingPeer,
    /// Offer is being (re)sent until accepted/rejected.
    Offering {
        next_offer_at: Instant,
        deadline: Instant,
    },
    Streaming(SendStream),
    /// Every chunk was acknowledged; waiting for the receiver's verdict.
    AwaitingResult { deadline: Instant },
    /// The receiver found segments whose bytes do not match their digest and
    /// asked for those chunks again.
    Repairing(RepairStream),
}

/// Retransmission state for the chunks of segments the receiver rejected.
pub(crate) struct RepairStream {
    /// Chunks that still have to be sent for the first time in this round.
    pub pending: Vec<u32>,
    /// Chunks that were sent and still wait for an ACK, with their last send time.
    pub inflight: HashMap<u32, Instant>,
    pub deadline: Instant,
}

pub(crate) struct SendStream {
    pub base: u32,
    pub next_seq: u32,
    pub total_chunks: u32,
    /// Per-chunk ACK bitset (1 bit per chunk, so large files stay compact).
    pub acked: Vec<u64>,
    /// Retransmission timestamps for the sliding window only, indexed by
    /// `seq % WINDOW_SIZE`. Chunks outside `[base, base + WINDOW_SIZE)` are not
    /// in flight, so a fixed window-sized ring is enough even for huge files.
    pub last_sent: Vec<Instant>,
    pub acked_bytes: u64,
    pub last_emit_at: Instant,
    pub sample_time: Instant,
    pub sample_bytes: u64,
    pub speed_bps: f64,
}

impl SendStream {
    fn is_acked(&self, seq: u32) -> bool {
        let idx = (seq / 64) as usize;
        idx < self.acked.len() && (self.acked[idx] >> (seq % 64)) & 1 != 0
    }

    fn mark_acked(&mut self, seq: u32) {
        let idx = (seq / 64) as usize;
        if idx < self.acked.len() {
            self.acked[idx] |= 1u64 << (seq % 64);
        }
    }
}

impl Outgoing {
    pub fn new(
        transfer_id: u64,
        path: PathBuf,
        name: String,
        digest: FileDigest,
        total_chunks: u32,
        chunk_size: u32,
        batch_index: u32,
        batch_total: u32,
    ) -> io::Result<Self> {
        let file = File::open(&path)?;
        let size = file.metadata()?.len();
        Ok(Self {
            transfer_id,
            file,
            path,
            name,
            size,
            chunk_size,
            total_chunks,
            hash_hex: digest.whole_hex,
            segment_chunks: digest.segment_chunks,
            segment_count: digest.segment_count,
            segment_root_hex: digest.root_hex,
            segment_digests: digest.segments,
            batch_index,
            batch_total,
            stage: SendStage::AwaitingPeer,
        })
    }

    pub fn offer_msg(&self) -> ControlMsg {
        ControlMsg::FileOffer {
            transfer_id: self.transfer_id,
            name: self.name.clone(),
            size: self.size,
            chunk_size: self.chunk_size,
            total_chunks: self.total_chunks,
            hash: self.hash_hex.clone(),
            batch_index: self.batch_index,
            batch_total: self.batch_total,
            segment_chunks: Some(self.segment_chunks),
            segment_count: Some(self.segment_count),
            segment_root: Some(self.segment_root_hex.clone()),
        }
    }

    /// Chunk sequence numbers covered by `segment`, clamped to the file.
    pub fn segment_seqs(&self, segment: u32) -> std::ops::Range<u32> {
        let first = segment.saturating_mul(self.segment_chunks);
        let last = first.saturating_add(self.segment_chunks).min(self.total_chunks);
        first..last
    }

    /// Read the bytes of chunk `seq` from disk (positional read, no seek).
    pub fn read_chunk(&self, seq: u32) -> io::Result<Vec<u8>> {
        let len = chunk_len(self.size, self.chunk_size, seq);
        let mut buf = vec![0u8; len as usize];
        read_exact_at(&self.file, seq as u64 * self.chunk_size as u64, &mut buf)?;
        Ok(buf)
    }

    pub fn begin_streaming(&mut self) {
        let n = self.total_chunks;
        let now = Instant::now();
        self.stage = SendStage::Streaming(SendStream {
            base: 0,
            next_seq: 0,
            total_chunks: n,
            acked: vec![0u64; (n as usize + 63) / 64],
            last_sent: vec![now; WINDOW_SIZE],
            acked_bytes: 0,
            last_emit_at: now,
            sample_time: now,
            sample_bytes: 0,
            speed_bps: 0.0,
        });
    }

    /// Queue the chunks of the given segments for retransmission.
    ///
    /// Merges into an already running repair round so a second `SegmentRepair`
    /// that overtakes the first one on the wire is not lost.
    pub fn begin_repair(&mut self, segments: &[u32], deadline: Instant) {
        let mut seqs: Vec<u32> = Vec::new();
        for segment in segments {
            seqs.extend(self.segment_seqs(*segment));
        }
        if seqs.is_empty() {
            return;
        }
        match &mut self.stage {
            SendStage::Repairing(r) => {
                for seq in seqs {
                    if !r.inflight.contains_key(&seq) && !r.pending.contains(&seq) {
                        r.pending.push(seq);
                    }
                }
                r.deadline = deadline;
            }
            _ => {
                self.stage = SendStage::Repairing(RepairStream {
                    pending: seqs,
                    inflight: HashMap::new(),
                    deadline,
                });
            }
        }
    }

    /// Record an ACK. Returns true if the send window base advanced.
    pub fn on_ack(&mut self, seq: u32) -> bool {
        match &mut self.stage {
            SendStage::Streaming(s) => {
                if seq >= s.total_chunks || s.is_acked(seq) {
                    return false;
                }
                s.mark_acked(seq);
                s.acked_bytes += chunk_len(self.size, self.chunk_size, seq) as u64;
                let before = s.base;
                while s.base < s.total_chunks && s.is_acked(s.base) {
                    s.base += 1;
                }
                s.base != before
            }
            SendStage::Repairing(r) => r.inflight.remove(&seq).is_some(),
            _ => false,
        }
    }

    pub fn acked_bytes(&self) -> u64 {
        match &self.stage {
            SendStage::Streaming(s) => s.acked_bytes,
            // Every chunk was acknowledged before a repair round could start.
            SendStage::AwaitingResult { .. } | SendStage::Repairing(_) => self.size,
            _ => 0,
        }
    }
}

fn update_speed(
    sample_time: &mut Instant,
    sample_bytes: &mut u64,
    speed_bps: &mut f64,
    total_bytes: u64,
    now: Instant,
) {
    let dt = now.duration_since(*sample_time).as_secs_f64();
    if dt >= 0.2 {
        let inst = total_bytes.saturating_sub(*sample_bytes) as f64 / dt;
        *speed_bps = if *speed_bps <= 0.0 {
            inst
        } else {
            *speed_bps * 0.55 + inst * 0.45
        };
        *sample_time = now;
        *sample_bytes = total_bytes;
    }
}

pub(crate) enum IncomingStage {
    /// Offer received, waiting for the user (or auto-accept).
    Offered,
    Receiving(ReceiveStream),
    /// All chunks arrived; hashing the file.
    Verifying,
    /// Verified; TransferResult is retransmitted until TransferAck arrives.
    ResultPending {
        next_send_at: Instant,
        deadline: Instant,
        ok: bool,
        message: String,
    },
    /// Completed and acknowledged; kept briefly to absorb duplicate data/offers.
    Done,
}

/// Segment layout announced by the sender. `None` means the peer only speaks
/// the legacy whole-file protocol and the file is verified in one pass at the
/// end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SegmentPlan {
    pub segment_chunks: u32,
    pub count: u32,
    pub root: [u8; DIGEST_LEN],
}

/// Lifecycle of one segment on the receiving side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SegmentStatus {
    /// Some of its chunks are still missing.
    Receiving,
    /// Every chunk is on disk; the expected digest still has to be pulled.
    AwaitingDigest,
    /// Digest known, queued for hashing.
    ReadyToVerify,
    /// A background job is hashing the segment's bytes on disk.
    Verifying,
    /// Bytes matched the digest. Nothing more to do for this segment.
    Verified,
    /// Bytes did not match; the chunks were dropped and are being resent.
    Repairing,
}

pub(crate) struct SegmentTracker {
    /// Expected digest per segment, filled in as the sender answers requests.
    pub digests: Vec<Option<[u8; DIGEST_LEN]>>,
    pub status: Vec<SegmentStatus>,
    /// Chunks of each segment currently on disk.
    pub chunks_in: Vec<u32>,
    /// How many times any segment had to be repaired.
    pub repairs: u32,
    pub last_digest_request_at: Option<Instant>,
    pub last_repair_request_at: Option<Instant>,
}

pub(crate) struct Incoming {
    pub transfer_id: u64,
    pub name: String,
    pub size: u64,
    pub chunk_size: u32,
    pub total_chunks: u32,
    pub hash_hex: String,
    pub dir: PathBuf,
    /// Chosen destination path (kept after verification moves the stage on).
    pub save_path: Option<PathBuf>,
    /// 1-based index of this file in the peer's batch.
    pub batch_index: u32,
    /// Total files in the peer's batch. Only counts files the peer will offer;
    /// each one is accepted or rejected individually.
    pub batch_total: u32,
    /// Segment layout, when the sender supports incremental verification.
    pub segment_plan: Option<SegmentPlan>,
    pub stage: IncomingStage,
}

pub(crate) struct ReceiveStream {
    pub file: File,
    pub save_path: PathBuf,
    /// Per-chunk received bitset (compact for large files).
    pub received: Vec<u64>,
    pub received_count: u32,
    pub bytes_received: u64,
    pub last_emit_at: Instant,
    pub sample_time: Instant,
    pub sample_bytes: u64,
    pub speed_bps: f64,
    pub segments: Option<SegmentTracker>,
}

impl Incoming {
    pub fn new(
        transfer_id: u64,
        name: String,
        size: u64,
        chunk_size: u32,
        total_chunks: u32,
        hash_hex: String,
        dir: PathBuf,
        batch_index: u32,
        batch_total: u32,
        segment_plan: Option<SegmentPlan>,
    ) -> Self {
        Self {
            transfer_id,
            name,
            size,
            chunk_size,
            total_chunks,
            hash_hex,
            dir,
            save_path: None,
            batch_index,
            batch_total,
            segment_plan,
            stage: IncomingStage::Offered,
        }
    }

    /// Create the destination file and start accepting chunks.
    pub fn accept(&mut self) -> io::Result<PathBuf> {
        let save_path = unique_save_path(&self.dir, &self.name)?;
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&save_path)?;
        // Do NOT eagerly pre-size the file with `set_len(size)`: on NTFS (and
        // especially spinning disks / some external volumes) extending a huge
        // file zero-fills the whole allocation while the engine task is blocked,
        // delaying FileAccept past the sender's offer timeout. Chunks are written
        // with positional writes; each write extends the file only as far as
        // needed (within the small in-flight window), so large files start
        // streaming immediately and grow incrementally.
        let now = Instant::now();
        let path_clone = save_path.clone();
        self.save_path = Some(save_path.clone());
        let segments = self.segment_plan.map(|plan| SegmentTracker {
            digests: vec![None; plan.count as usize],
            status: vec![SegmentStatus::Receiving; plan.count as usize],
            chunks_in: vec![0; plan.count as usize],
            repairs: 0,
            last_digest_request_at: None,
            last_repair_request_at: None,
        });
        self.stage = IncomingStage::Receiving(ReceiveStream {
            file,
            save_path,
            received: vec![0u64; (self.total_chunks as usize + 63) / 64],
            received_count: 0,
            bytes_received: 0,
            last_emit_at: now,
            sample_time: now,
            sample_bytes: 0,
            speed_bps: 0.0,
            segments,
        });
        Ok(path_clone)
    }

    pub fn save_path(&self) -> Option<&Path> {
        self.save_path.as_deref()
    }

    /// True when the sender announced a segment layout and this side tracks it.
    pub fn has_segments(&self) -> bool {
        self.segment_plan.is_some()
    }

    /// Segment index a chunk belongs to.
    pub fn segment_of(&self, seq: u32) -> Option<u32> {
        let plan = self.segment_plan?;
        let seg = seq / plan.segment_chunks;
        (seg < plan.count).then_some(seg)
    }

    /// Byte range `(offset, len)` covered by `segment`.
    pub fn segment_range(&self, segment: u32) -> Option<(u64, u64)> {
        let plan = self.segment_plan?;
        if segment >= plan.count {
            return None;
        }
        let first_chunk = segment * plan.segment_chunks;
        let offset = first_chunk as u64 * self.chunk_size as u64;
        let len = self.size.saturating_sub(offset).min(plan.segment_chunks as u64 * self.chunk_size as u64);
        Some((offset, len))
    }

    /// Number of chunks `segment` consists of.
    fn segment_chunk_total(&self, segment: u32) -> u32 {
        let Some(plan) = self.segment_plan else { return 0 };
        let first = segment * plan.segment_chunks;
        self.total_chunks.saturating_sub(first).min(plan.segment_chunks)
    }

    /// Release the write handle and move into the verifying stage.
    ///
    /// The write handle must be closed before the file can be hashed, so it is
    /// dropped here. Returns the path that still has to be verified.
    pub fn begin_verify(&mut self) -> Option<PathBuf> {
        let old = std::mem::replace(&mut self.stage, IncomingStage::Verifying);
        let IncomingStage::Receiving(s) = old else {
            return None;
        };
        let save_path = s.save_path.clone();
        drop(s);
        Some(save_path)
    }

    /// Release the write handle and report everything the background
    /// verification needs: the path, the expected digest and the expected
    /// size.
    pub fn begin_verify_with_expectation(&mut self) -> Option<(PathBuf, String, u64)> {
        let path = self.begin_verify()?;
        let expected_hash = self.hash_hex.clone();
        let size = self.size;
        Some((path, expected_hash, size))
    }

    /// Store one chunk. Returns `true` if it was new (and therefore should be ACKed
    /// and counted), `false` for duplicates. An already-received chunk should
    /// still be ACKed by the caller.
    /// Check/update one bit in the receiver's compact received bitset.
    fn is_received(s: &ReceiveStream, seq: u32) -> bool {
        let idx = (seq / 64) as usize;
        idx < s.received.len() && (s.received[idx] >> (seq % 64)) & 1 != 0
    }

    pub fn store_chunk(&mut self, seq: u32, payload: &[u8]) -> io::Result<bool> {
        let total_chunks = self.total_chunks;
        let segment_of = self.segment_of(seq);
        let segment_total = segment_of.map(|s| self.segment_chunk_total(s));
        let IncomingStage::Receiving(s) = &mut self.stage else {
            return Ok(false);
        };
        if seq >= total_chunks || Self::is_received(s, seq) {
            return Ok(false);
        }
        let offset = seq as u64 * self.chunk_size as u64;
        write_all_at(&s.file, offset, payload)?;
        let idx = (seq / 64) as usize;
        s.received[idx] |= 1u64 << (seq % 64);
        s.received_count += 1;
        s.bytes_received += payload.len() as u64;

        if let (Some(seg), Some(total)) = (segment_of, segment_total) {
            if let Some(tracker) = s.segments.as_mut() {
                let slot = seg as usize;
                tracker.chunks_in[slot] += 1;
                if tracker.chunks_in[slot] >= total {
                    tracker.status[slot] = if tracker.digests[slot].is_some() {
                        SegmentStatus::ReadyToVerify
                    } else {
                        SegmentStatus::AwaitingDigest
                    };
                } else {
                    tracker.status[slot] = SegmentStatus::Receiving;
                }
            }
        }
        Ok(true)
    }

    /// Segments whose bytes are on disk and whose digest is known. Marks them
    /// as `Verifying` and returns at most `limit` of them.
    pub fn take_ready_segments(&mut self, limit: usize) -> Vec<u32> {
        let IncomingStage::Receiving(s) = &mut self.stage else {
            return Vec::new();
        };
        let Some(tracker) = s.segments.as_mut() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (i, status) in tracker.status.iter_mut().enumerate() {
            if out.len() >= limit {
                break;
            }
            if *status == SegmentStatus::ReadyToVerify {
                *status = SegmentStatus::Verifying;
                out.push(i as u32);
            }
        }
        out
    }

    /// Remember a digest the sender published for `segment`.
    pub fn set_segment_digest(&mut self, segment: u32, digest: [u8; DIGEST_LEN]) {
        let IncomingStage::Receiving(s) = &mut self.stage else {
            return;
        };
        let Some(tracker) = s.segments.as_mut() else {
            return;
        };
        let Some(slot) = tracker.digests.get_mut(segment as usize) else {
            return;
        };
        if slot.is_some() {
            return;
        }
        *slot = Some(digest);
        if tracker.status[segment as usize] == SegmentStatus::AwaitingDigest {
            tracker.status[segment as usize] = SegmentStatus::ReadyToVerify;
        }
    }

    /// First run of segments that are complete but still lack a digest.
    /// Returns `(first, count)` for one request message.
    pub fn missing_digest_request(&mut self, max: u32) -> Option<(u32, u32)> {
        let IncomingStage::Receiving(s) = &mut self.stage else {
            return None;
        };
        let tracker = s.segments.as_mut()?;
        let first = tracker
            .status
            .iter()
            .position(|st| *st == SegmentStatus::AwaitingDigest)? as u32;
        let count = tracker
            .status
            .iter()
            .skip(first as usize)
            .take(max as usize)
            .count() as u32;
        tracker.last_digest_request_at = Some(Instant::now());
        Some((first, count.max(1)))
    }

    /// Segments currently waiting for retransmitted chunks.
    pub fn segments_awaiting_repair(&self) -> Vec<u32> {
        let IncomingStage::Receiving(s) = &self.stage else {
            return Vec::new();
        };
        let Some(tracker) = s.segments.as_ref() else {
            return Vec::new();
        };
        tracker
            .status
            .iter()
            .enumerate()
            .filter(|(_, st)| **st == SegmentStatus::Repairing)
            .map(|(i, _)| i as u32)
            .collect()
    }

    pub fn note_repair_request(&mut self) {
        if let IncomingStage::Receiving(s) = &mut self.stage {
            if let Some(tracker) = s.segments.as_mut() {
                tracker.last_repair_request_at = Some(Instant::now());
            }
        }
    }

    pub fn last_repair_request_at(&self) -> Option<Instant> {
        match &self.stage {
            IncomingStage::Receiving(s) => s.segments.as_ref()?.last_repair_request_at,
            _ => None,
        }
    }

    pub fn last_digest_request_at(&self) -> Option<Instant> {
        match &self.stage {
            IncomingStage::Receiving(s) => s.segments.as_ref()?.last_digest_request_at,
            _ => None,
        }
    }

    /// Apply the verdict of a segment verification job.
    ///
    /// On a mismatch the segment's chunks are dropped from the received
    /// bitset, so the retransmitted chunks are accepted and counted again.
    /// Returns `Err(())` when the repair budget is exhausted.
    pub fn apply_segment_result(&mut self, segment: u32, ok: bool, max_repairs: u32) -> Result<(), ()> {
        let chunk_size = self.chunk_size;
        let size = self.size;
        let total_chunks = self.total_chunks;
        let first_chunk = segment * self.segment_plan.map(|p| p.segment_chunks).unwrap_or(1);
        let last_chunk = (first_chunk + self.segment_plan.map(|p| p.segment_chunks).unwrap_or(1))
            .min(total_chunks);
        let IncomingStage::Receiving(s) = &mut self.stage else {
            return Ok(());
        };
        let Some(tracker) = s.segments.as_mut() else {
            return Ok(());
        };
        let slot = segment as usize;
        if slot >= tracker.status.len() {
            return Ok(());
        }
        if ok {
            tracker.status[slot] = SegmentStatus::Verified;
            return Ok(());
        }
        tracker.repairs += 1;
        if tracker.repairs > max_repairs {
            return Err(());
        }
        for seq in first_chunk..last_chunk {
            let idx = (seq / 64) as usize;
            if idx < s.received.len() && (s.received[idx] >> (seq % 64)) & 1 != 0 {
                s.received[idx] &= !(1u64 << (seq % 64));
                s.received_count = s.received_count.saturating_sub(1);
                s.bytes_received = s
                    .bytes_received
                    .saturating_sub(chunk_len(size, chunk_size, seq) as u64);
            }
        }
        tracker.chunks_in[slot] = 0;
        tracker.status[slot] = SegmentStatus::Repairing;
        Ok(())
    }

    /// Expected digest of `segment`, if the sender already published it.
    pub fn segment_digest(&self, segment: u32) -> Option<[u8; DIGEST_LEN]> {
        let IncomingStage::Receiving(s) = &self.stage else {
            return None;
        };
        s.segments.as_ref()?.digests.get(segment as usize).copied().flatten()
    }

    /// Every segment verified against its digest.
    pub fn all_segments_verified(&self) -> bool {
        let IncomingStage::Receiving(s) = &self.stage else {
            return false;
        };
        let Some(tracker) = s.segments.as_ref() else {
            return false;
        };
        !tracker.status.is_empty()
            && tracker.status.iter().all(|st| *st == SegmentStatus::Verified)
    }

    /// Merkle root over the digests the sender published, for comparison with
    /// the root announced in the offer.
    pub fn segment_root(&self) -> Option<[u8; DIGEST_LEN]> {
        let IncomingStage::Receiving(s) = &self.stage else {
            return None;
        };
        let tracker = s.segments.as_ref()?;
        let mut leaves = Vec::with_capacity(tracker.digests.len());
        for digest in &tracker.digests {
            leaves.push((*digest)?);
        }
        Some(crate::util::merkle_root(&leaves))
    }

    /// Flush the received bytes to stable storage.
    pub fn sync(&self) -> io::Result<()> {
        match &self.stage {
            IncomingStage::Receiving(s) => s.file.sync_all(),
            _ => Ok(()),
        }
    }

    pub fn is_complete(&self) -> bool {
        match &self.stage {
            IncomingStage::Receiving(s) => s.received_count >= self.total_chunks,
            _ => false,
        }
    }
}

/// Verify the completed file on disk against the offered BLAKE3 hash.
/// Returns `(ok, message)`. A corrupted file is removed.
///
/// This only touches the file on disk, so it can run on a background thread
/// while the engine keeps servicing the network.
pub(crate) fn verify_file(
    save_path: &Path,
    expected_hash: &str,
    expected_size: u64,
) -> io::Result<(bool, String)> {
    let actual = hash_file(save_path)?;
    let meta_len = std::fs::metadata(save_path)?.len();
    let ok = meta_len == expected_size && actual.eq_ignore_ascii_case(expected_hash);
    let message = if ok {
        crate::i18n::tr("BLAKE3 校验通过", "BLAKE3 verification passed").to_string()
    } else {
        if crate::i18n::is_zh() {
            format!(
                "BLAKE3 校验失败（期望 {}，实际 {}）",
                &expected_hash[..expected_hash.len().min(12)],
                &actual[..actual.len().min(12)]
            )
        } else {
            format!(
                "BLAKE3 verification failed (expected {}, got {})",
                &expected_hash[..expected_hash.len().min(12)],
                &actual[..actual.len().min(12)]
            )
        }
    };
    if !ok {
        let _ = std::fs::remove_file(save_path);
    }
    Ok((ok, message))
}

/// Verify the completed file on disk against the offered BLAKE3 hash.
/// Returns `(ok, message)`. A corrupted file is removed.
#[cfg(test)]
pub(crate) fn verify_incoming(incoming: &mut Incoming) -> io::Result<(bool, String)> {
    let old = std::mem::replace(&mut incoming.stage, IncomingStage::Verifying);
    let IncomingStage::Receiving(s) = old else {
        return Ok((
            false,
            crate::i18n::tr("传输状态异常", "Unexpected transfer state").into(),
        ));
    };
    let save_path = s.save_path.clone();
    // Drop the write handle so the file can be mapped/hashed freely. Data was
    // written through the OS cache (unbuffered positional writes), so it is
    // immediately visible to the hash reader; an fsync here would only stall
    // verification behind a full disk flush.
    drop(s);

    verify_file(&save_path, &incoming.hash_hex, incoming.size)
}

/// Hash one segment of a received file by reading its bytes back from disk.
///
/// Runs on a background thread: the range is at most one segment, so it is
/// served from the page cache the positional writes just filled, and the cost
/// is spread over the transfer instead of adding a second full pass at the end.
pub(crate) fn verify_segment(
    save_path: &Path,
    offset: u64,
    len: u64,
    expected: &[u8; DIGEST_LEN],
) -> io::Result<bool> {
    let actual = hash_file_range(save_path, offset, len)?;
    Ok(&actual == expected)
}

/// Delete a partially received file and return the incoming state to `Done`.
pub(crate) fn discard_incoming(incoming: &mut Incoming) {
    let old = std::mem::replace(&mut incoming.stage, IncomingStage::Done);
    if let IncomingStage::Receiving(s) = old {
        let path = s.save_path.clone();
        drop(s);
        let _ = std::fs::remove_file(path);
    }
}

// ---------------------------------------------------------------------------
// Timer ticks (no I/O; the engine executes the returned actions)
// ---------------------------------------------------------------------------

/// Result of one sender timer tick, consumed by the engine which performs I/O.
pub(crate) enum SendTick {
    OfferReady,
    OfferTimeout,
    Chunks(Vec<u32>),
    AllAcked(u64),
    /// A repair round finished: every retransmitted chunk was acknowledged.
    RepairDone,
    ResultTimeout,
    Progress { bytes: u64, speed: f64 },
}

impl Outgoing {
    /// Advance timers and collect actions. No I/O happens here.
    pub fn tick(
        &mut self,
        now: Instant,
        rto: std::time::Duration,
        emit_interval: std::time::Duration,
        result_timeout: std::time::Duration,
    ) -> Vec<SendTick> {
        let mut out = Vec::new();
        match &mut self.stage {
            SendStage::AwaitingPeer => {}
            SendStage::Offering {
                next_offer_at,
                deadline,
            } => {
                if now >= *deadline {
                    out.push(SendTick::OfferTimeout);
                } else if now >= *next_offer_at {
                    *next_offer_at = now + std::time::Duration::from_millis(500);
                    out.push(SendTick::OfferReady);
                }
            }
            SendStage::Streaming(s) => {
                let window_end = s
                    .base
                    .saturating_add(WINDOW_SIZE as u32)
                    .min(s.total_chunks);
                let mut seqs = Vec::new();
                while s.next_seq < window_end {
                    let seq = s.next_seq;
                    s.last_sent[(seq as usize) % WINDOW_SIZE] = now;
                    s.next_seq += 1;
                    seqs.push(seq);
                }
                for seq in s.base..s.next_seq {
                    if !s.is_acked(seq) {
                        let slot = (seq as usize) % WINDOW_SIZE;
                        if now.duration_since(s.last_sent[slot]) >= rto {
                            s.last_sent[slot] = now;
                            seqs.push(seq);
                        }
                    }
                }
                if !seqs.is_empty() {
                    out.push(SendTick::Chunks(seqs));
                }
                if s.base >= s.total_chunks {
                    let size = self.size;
                    self.stage = SendStage::AwaitingResult {
                        deadline: now + result_timeout,
                    };
                    out.push(SendTick::AllAcked(size));
                } else {
                    update_speed(
                        &mut s.sample_time,
                        &mut s.sample_bytes,
                        &mut s.speed_bps,
                        s.acked_bytes,
                        now,
                    );
                    if now.duration_since(s.last_emit_at) >= emit_interval {
                        s.last_emit_at = now;
                        out.push(SendTick::Progress {
                            bytes: s.acked_bytes,
                            speed: s.speed_bps,
                        });
                    }
                }
            }
            SendStage::AwaitingResult { deadline } => {
                if now >= *deadline {
                    out.push(SendTick::ResultTimeout);
                }
            }
            SendStage::Repairing(r) => {
                let mut seqs = Vec::new();
                while !r.pending.is_empty() && r.inflight.len() < WINDOW_SIZE {
                    let seq = r.pending.remove(0);
                    r.inflight.insert(seq, now);
                    seqs.push(seq);
                }
                for (seq, sent_at) in r.inflight.iter_mut() {
                    if now.duration_since(*sent_at) >= rto {
                        *sent_at = now;
                        seqs.push(*seq);
                    }
                }
                if !seqs.is_empty() {
                    out.push(SendTick::Chunks(seqs));
                }
                if r.pending.is_empty() && r.inflight.is_empty() {
                    self.stage = SendStage::AwaitingResult {
                        deadline: now + result_timeout,
                    };
                    out.push(SendTick::RepairDone);
                } else if now >= r.deadline {
                    out.push(SendTick::ResultTimeout);
                }
            }
        }
        out
    }
}

/// Result of one receiver timer tick.
pub(crate) enum RecvTick {
    Progress { bytes: u64, speed: f64 },
    ResendResult { ok: bool, message: String },
    ResultSettled,
}

impl Incoming {
    /// Advance timers and collect actions for the receiver.
    pub fn tick(&mut self, now: Instant, emit_interval: std::time::Duration) -> Vec<RecvTick> {
        let mut out = Vec::new();
        match &mut self.stage {
            IncomingStage::Receiving(s) => {
                update_speed(
                    &mut s.sample_time,
                    &mut s.sample_bytes,
                    &mut s.speed_bps,
                    s.bytes_received,
                    now,
                );
                if now.duration_since(s.last_emit_at) >= emit_interval {
                    s.last_emit_at = now;
                    out.push(RecvTick::Progress {
                        bytes: s.bytes_received,
                        speed: s.speed_bps,
                    });
                }
            }
            IncomingStage::ResultPending {
                next_send_at,
                deadline,
                ok,
                message,
            } => {
                if now >= *deadline {
                    self.stage = IncomingStage::Done;
                    out.push(RecvTick::ResultSettled);
                } else if now >= *next_send_at {
                    *next_send_at = now + std::time::Duration::from_millis(450);
                    out.push(RecvTick::ResendResult {
                        ok: *ok,
                        message: message.clone(),
                    });
                }
            }
            _ => {}
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use punch_proto::{CHUNK_SIZE, MAX_CHUNKS};

    #[test]
    fn incoming_accept_is_immediate_and_handles_out_of_order_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let chunk_size = CHUNK_SIZE;
        let last_len = 100u32;
        let size = chunk_size as u64 * 2 + last_len as u64;
        let data: Vec<u8> = (0..size as usize).map(|i| (i % 251) as u8).collect();
        let total_chunks = 3;
        let mut inc = Incoming::new(
            7,
            "large.bin".into(),
            size,
            chunk_size,
            total_chunks,
            blake3::hash(&data).to_hex().to_string(),
            dir.path().to_path_buf(),
            1,
            1,
            None,
        );
        let save = inc.accept().unwrap();
        // No eager `set_len`: accepting is instant and the file starts empty.
        assert_eq!(std::fs::metadata(&save).unwrap().len(), 0);

        // Out-of-order: the final (short) chunk at an offset far past EOF first.
        assert!(inc.store_chunk(2, &data[2300..]).unwrap());
        assert!(!inc.store_chunk(2, &data[2300..]).unwrap());
        assert_eq!(std::fs::metadata(&save).unwrap().len(), size);
        assert!(!inc.is_complete());

        assert!(inc.store_chunk(0, &data[..1150]).unwrap());
        assert!(!inc.is_complete());
        assert!(inc.store_chunk(1, &data[1150..2300]).unwrap());
        assert!(inc.is_complete());
        assert_eq!(std::fs::metadata(&save).unwrap().len(), size);

        let (ok, msg) = verify_incoming(&mut inc).unwrap();
        assert!(ok, "{msg}");
        assert_eq!(std::fs::read(&save).unwrap(), data);
        assert!(total_chunks <= MAX_CHUNKS);
    }

    #[test]
    fn sender_bitset_tracks_more_than_64_chunks_and_retransmits_unacked() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("many.bin");
        let chunk_size = 1150u32;
        let total_chunks = 130u32;
        let data = vec![0u8; total_chunks as usize * chunk_size as usize];
        std::fs::write(&path, &data).unwrap();

        let mut out = Outgoing::new(
            9,
            path.clone(),
            "many.bin".into(),
            crate::util::digest_file(&path, chunk_size, punch_proto::SEGMENT_CHUNKS).unwrap(),
            total_chunks,
            chunk_size,
            1,
            1,
        )
        .unwrap();
        out.begin_streaming();
        let t0 = Instant::now();
        let rto = std::time::Duration::from_millis(280);
        let emit = std::time::Duration::from_millis(100);
        let result_timeout = std::time::Duration::from_secs(20);

        let first = out.tick(t0, rto, emit, result_timeout);
        let SendTick::Chunks(seqs) = &first[0] else { panic!("expected chunks") };
        assert_eq!(seqs.len(), WINDOW_SIZE);
        assert_eq!(seqs[0], 0);
        assert_eq!(seqs[WINDOW_SIZE - 1], (WINDOW_SIZE - 1) as u32);

        // No retransmission before the RTO; unacked chunks retransmit after it.
        let early = out.tick(t0 + std::time::Duration::from_millis(100), rto, emit, result_timeout);
        assert!(!early.iter().any(|t| matches!(t, SendTick::Chunks(_))));

        // Acknowledge everything except one chunk in the second bitset word.
        for seq in 0..total_chunks {
            if seq != 64 {
                out.on_ack(seq);
            }
        }
        assert_eq!(out.acked_bytes(), (total_chunks as u64 - 1) * chunk_size as u64);

        let retry = out.tick(t0 + std::time::Duration::from_millis(300), rto, emit, result_timeout);
        let mut retried: Vec<u32> = Vec::new();
        for t in retry {
            match t {
                SendTick::Chunks(s) => retried.extend(s),
                SendTick::AllAcked(size) => panic!("must not finish yet: {size}"),
                _ => {}
            }
        }
        // Base is stuck at 64, so the window offers chunks up to 64+128=192
        // (capped at 130): late chunks plus the missing chunk 64 retransmit.
        assert!(retried.contains(&64), "missing chunk 64 must retransmit: {retried:?}");
        assert!(!retried.contains(&0));
        assert!(!retried.contains(&65));

        assert!(out.on_ack(64));
        let done = out.tick(t0 + std::time::Duration::from_millis(400), rto, emit, result_timeout);
        assert!(done.iter().any(|t| matches!(t, SendTick::AllAcked(_))));
        let stage = out.tick(t0 + std::time::Duration::from_secs(21), rto, emit, result_timeout);
        assert!(stage.iter().any(|t| matches!(t, SendTick::ResultTimeout)));
    }

    fn segment_fixture(dir: &Path, chunk_size: u32, total_chunks: u32) -> (Vec<u8>, PathBuf) {
        let data: Vec<u8> = (0..(chunk_size as usize * total_chunks as usize))
            .map(|i| (i % 251) as u8)
            .collect();
        let path = dir.join("segments.bin");
        std::fs::write(&path, &data).unwrap();
        (data, path)
    }

    #[test]
    fn receiver_verifies_segments_incrementally_and_repairs_a_bad_one() {
        let dir = tempfile::tempdir().unwrap();
        let chunk_size = CHUNK_SIZE;
        let total_chunks = 10u32;
        let segment_chunks = 4u32;
        let (data, src_path) = segment_fixture(dir.path(), chunk_size, total_chunks);
        let digest = crate::util::digest_file(&src_path, chunk_size, segment_chunks).unwrap();
        assert_eq!(digest.segment_count, 3, "4 + 4 + 2 chunks");

        let plan = SegmentPlan {
            segment_chunks,
            count: digest.segment_count,
            root: crate::util::digest_from_hex(&digest.root_hex).unwrap(),
        };
        let mut inc = Incoming::new(
            3,
            "segments.bin".into(),
            data.len() as u64,
            chunk_size,
            total_chunks,
            digest.whole_hex.clone(),
            dir.path().to_path_buf(),
            1,
            1,
            Some(plan),
        );
        let save = inc.accept().unwrap();

        let store = |inc: &mut Incoming, seq: u32| {
            let start = seq as usize * chunk_size as usize;
            let end = (start + chunk_size as usize).min(data.len());
            inc.store_chunk(seq, &data[start..end]).unwrap()
        };
        // Out of order on purpose: segment 1 completes before segment 0.
        for seq in [4u32, 5, 6, 7, 0, 1, 2, 3, 8, 9] {
            assert!(store(&mut inc, seq));
        }
        assert!(inc.is_complete());
        assert!(!inc.all_segments_verified(), "digests are still missing");
        assert_eq!(inc.missing_digest_request(12), Some((0, 3)));

        for seg in 0..plan.count {
            inc.set_segment_digest(seg, digest.segments[seg as usize]);
        }
        assert_eq!(inc.take_ready_segments(8).len(), 3);

        for seg in 0..plan.count {
            let (offset, len) = inc.segment_range(seg).unwrap();
            let expected = inc.segment_digest(seg).unwrap();
            assert!(verify_segment(&save, offset, len, &expected).unwrap());
            assert!(inc.apply_segment_result(seg, true, 3).is_ok());
        }
        assert!(inc.all_segments_verified());
        assert_eq!(inc.segment_root(), Some(plan.root));

        // Corrupt segment 1 on disk and re-verify: only that segment fails.
        let (offset, len) = inc.segment_range(1).unwrap();
        let mut byte = [0u8; 1];
        crate::util::read_exact_at(&std::fs::File::open(&save).unwrap(), offset, &mut byte).unwrap();
        let handle = std::fs::OpenOptions::new().write(true).open(&save).unwrap();
        crate::util::write_all_at(&handle, offset, &[byte[0] ^ 0xff]).unwrap();
        drop(handle);
        let expected = inc.segment_digest(1).unwrap();
        assert!(!verify_segment(&save, offset, len, &expected).unwrap());

        assert!(inc.apply_segment_result(1, false, 3).is_ok());
        assert!(!inc.is_complete(), "the bad segment's chunks were dropped");
        assert_eq!(inc.segments_awaiting_repair(), vec![1]);
        assert!(!inc.all_segments_verified(), "segment 1 still needs repair");

        // Retransmitted chunks are accepted again and the segment re-verifies.
        for seq in 4..8 {
            assert!(store(&mut inc, seq));
        }
        assert!(inc.is_complete());
        assert_eq!(inc.take_ready_segments(8), vec![1]);
        let expected = inc.segment_digest(1).unwrap();
        assert!(verify_segment(&save, offset, len, &expected).unwrap());
        assert!(inc.apply_segment_result(1, true, 3).is_ok());
        assert!(inc.all_segments_verified());
        assert_eq!(std::fs::read(&save).unwrap(), data);
    }

    #[test]
    fn repair_budget_is_enforced() {
        let dir = tempfile::tempdir().unwrap();
        let chunk_size = CHUNK_SIZE;
        let total_chunks = 4u32;
        let segment_chunks = 4u32;
        let (data, src_path) = segment_fixture(dir.path(), chunk_size, total_chunks);
        let digest = crate::util::digest_file(&src_path, chunk_size, segment_chunks).unwrap();
        let plan = SegmentPlan {
            segment_chunks,
            count: 1,
            root: crate::util::digest_from_hex(&digest.root_hex).unwrap(),
        };
        let mut inc = Incoming::new(
            4,
            "segments.bin".into(),
            data.len() as u64,
            chunk_size,
            total_chunks,
            digest.whole_hex.clone(),
            dir.path().to_path_buf(),
            1,
            1,
            Some(plan),
        );
        inc.accept().unwrap();
        for seq in 0..total_chunks {
            let start = seq as usize * chunk_size as usize;
            inc.store_chunk(seq, &data[start..start + chunk_size as usize]).unwrap();
        }
        assert!(inc.apply_segment_result(0, false, 1).is_ok());
        assert!(
            inc.apply_segment_result(0, false, 1).is_err(),
            "the second failure must exceed a budget of one repair"
        );
    }

    #[test]
    fn sender_retransmits_only_the_repaired_segment() {
        let dir = tempfile::tempdir().unwrap();
        let chunk_size = CHUNK_SIZE;
        let total_chunks = 10u32;
        let segment_chunks = 4u32;
        let (_data, path) = segment_fixture(dir.path(), chunk_size, total_chunks);
        let digest = crate::util::digest_file(&path, chunk_size, segment_chunks).unwrap();
        let mut out = Outgoing::new(5, path, "segments.bin".into(), digest, total_chunks, chunk_size, 1, 1).unwrap();
        out.begin_streaming();

        let t0 = Instant::now();
        let rto = std::time::Duration::from_millis(280);
        let emit = std::time::Duration::from_millis(100);
        let result_timeout = std::time::Duration::from_secs(20);
        for seq in 0..total_chunks {
            out.on_ack(seq);
        }
        let done = out.tick(t0, rto, emit, result_timeout);
        assert!(done.iter().any(|t| matches!(t, SendTick::AllAcked(_))));

        out.begin_repair(&[1], t0 + std::time::Duration::from_secs(30));
        let first = out.tick(t0, rto, emit, result_timeout);
        let SendTick::Chunks(seqs) = &first[0] else { panic!("expected repair chunks") };
        assert_eq!(seqs, &[4, 5, 6, 7], "only segment 1 is retransmitted");

        // Unacknowledged repair chunks are retransmitted after the RTO.
        let retry = out.tick(t0 + std::time::Duration::from_millis(300), rto, emit, result_timeout);
        assert!(retry.iter().any(|t| matches!(t, SendTick::Chunks(_))));

        for seq in 4..8 {
            assert!(out.on_ack(seq));
        }
        let finished = out.tick(t0 + std::time::Duration::from_millis(400), rto, emit, result_timeout);
        assert!(finished.iter().any(|t| matches!(t, SendTick::RepairDone)));
        assert!(matches!(out.stage, SendStage::AwaitingResult { .. }));
    }
}
