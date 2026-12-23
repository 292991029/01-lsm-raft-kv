use std::ops::Range;

use bytes::Bytes;
use rand_chacha::ChaCha8Rng;
use rand_core::{RngCore, SeedableRng};

use crate::error::{KvError, Result};

/// Logical clock abstraction. Core code must never read OS wall time directly.
pub trait Clock {
    fn now_ms(&self) -> u64;
}

/// Deterministic pseudo-random number generator abstraction.
pub trait DeterministicRng {
    fn next_u64(&mut self) -> u64;

    /// Returns a uniformly distributed value in `[range.start, range.end)`.
    /// Panics if `range` is empty (caller programming error).
    fn gen_range(&mut self, range: Range<u64>) -> u64;
}

/// Deterministic `ChaCha8Rng` wrapper implementing [`DeterministicRng`].
#[derive(Clone, Debug)]
pub struct SeededRng(ChaCha8Rng);

impl SeededRng {
    pub fn from_seed_u64(seed: u64) -> Self {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&seed.to_le_bytes());
        // Derive remaining bytes deterministically via splitmix64 mixing.
        let mut state = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        for chunk in bytes[8..].chunks_exact_mut(8) {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            chunk.copy_from_slice(&z.to_le_bytes());
        }
        Self(ChaCha8Rng::from_seed(bytes))
    }
}

impl DeterministicRng for SeededRng {
    fn next_u64(&mut self) -> u64 {
        self.0.next_u64()
    }

    fn gen_range(&mut self, range: Range<u64>) -> u64 {
        assert!(
            range.start < range.end,
            "gen_range called with empty range {:?}..{:?}",
            range.start,
            range.end
        );
        let span = range.end - range.start;
        if span == 1 {
            return range.start;
        }
        // Unbiased rejection sampling (Lemire-style threshold).
        let zone = u64::MAX - (u64::MAX % span);
        loop {
            let v = self.0.next_u64();
            if v < zone {
                return range.start + (v % span);
            }
        }
    }
}

/// Abstract single-directory filesystem.
///
/// File names must be single-segment UTF-8 names relative to the data root
/// (e.g. `"wal_000001.log"`, `"sst_000003.sst"`, `"MANIFEST-000001"`, `"CURRENT"`).
pub trait FileSystem {
    type Writable: WritableFile;
    type Readable: ReadableFile;

    /// Open a file for appending; creates it if absent.
    /// Creating a new directory entry requires `sync_dir()` for crash durability.
    fn open_append(&self, name: &str) -> Result<Self::Writable>;

    /// Exclusively create a new file. Returns `KvError::AlreadyExists` if it already exists.
    fn create_new(&self, name: &str) -> Result<Self::Writable>;

    /// Open an existing file for random-access reads.
    fn open_read(&self, name: &str) -> Result<Self::Readable>;

    /// Atomically rename `from` to `to`, replacing `to` if it exists (POSIX `rename(2)`).
    fn rename(&self, from: &str, to: &str) -> Result<()>;

    /// Remove a file (POSIX `unlink(2)`).
    fn remove(&self, name: &str) -> Result<()>;

    /// List all file names in the data root, sorted lexicographically for determinism.
    fn list_dir(&self) -> Result<Vec<String>>;

    /// Durability barrier for directory entry changes (`create_new`, `rename`, `remove`).
    fn sync_dir(&self) -> Result<()>;
}

pub trait WritableFile {
    /// Append bytes. Returning `Ok(())` does not guarantee crash durability until `sync_data()`.
    fn write_all(&mut self, data: &[u8]) -> Result<()>;

    /// Flush all prior writes of this file to stable storage (`fdatasync`/`fsync`).
    fn sync_data(&mut self) -> Result<()>;

    /// Truncate the file to `size` bytes (best-effort rollback of an unsynced tail after I/O error).
    fn truncate(&mut self, _size: u64) -> Result<()> {
        Err(KvError::Io("writable file truncate unsupported".into()))
    }
}

pub trait ReadableFile {
    /// Read exactly `len` bytes starting at `offset`.
    /// Returns `Err` if the range exceeds the file length.
    fn read_at(&self, offset: u64, len: usize) -> Result<Bytes>;

    /// Return the logical file length in bytes.
    fn len(&self) -> Result<u64>;

    fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
}
