use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use lsm_raft_core::env::{Clock, FileSystem, ReadableFile, WritableFile};
use lsm_raft_core::error::{KvError, Result};

/// Real OS wall-clock adapter implementing [`Clock`].
#[derive(Clone, Copy, Debug, Default)]
pub struct StdClock;

impl Clock for StdClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// Real OS single-directory filesystem adapter implementing [`FileSystem`].
#[derive(Clone, Debug)]
pub struct StdFs {
    root: PathBuf,
}

impl StdFs {
    pub fn open_dir(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root).map_err(map_io)?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn path_for(&self, name: &str) -> Result<PathBuf> {
        if name.is_empty() || name.contains('/') || name.contains('\\') || name == "." || name == ".." {
            return Err(KvError::InvalidArgument(format!(
                "invalid single-segment filename: {name:?}"
            )));
        }
        Ok(self.root.join(name))
    }
}

fn map_io(err: io::Error) -> KvError {
    match err.kind() {
        io::ErrorKind::NotFound => KvError::NotFound(err.to_string()),
        io::ErrorKind::AlreadyExists => KvError::AlreadyExists(err.to_string()),
        _ => KvError::Io(err.to_string()),
    }
}

pub struct StdWritableFile {
    file: File,
}

impl WritableFile for StdWritableFile {
    fn write_all(&mut self, data: &[u8]) -> Result<()> {
        self.file.write_all(data).map_err(map_io)
    }

    fn sync_data(&mut self) -> Result<()> {
        self.file.sync_data().map_err(map_io)
    }

    fn truncate(&mut self, size: u64) -> Result<()> {
        use std::io::{Seek, SeekFrom};
        self.file.set_len(size).map_err(map_io)?;
        self.file.seek(SeekFrom::Start(size)).map_err(map_io)?;
        Ok(())
    }
}

pub struct StdReadableFile {
    file: File,
    len: u64,
}

impl ReadableFile for StdReadableFile {
    fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| KvError::Corruption("read offset overflow".into()))?;
        if end > self.len {
            return Err(KvError::Corruption(format!(
                "read range [{offset}, {end}) exceeds file len {}",
                self.len
            )));
        }

        let mut buf = vec![0u8; len];
        read_exact_at(&self.file, offset, &mut buf)?;
        Ok(Bytes::from(buf))
    }

    fn len(&self) -> Result<u64> {
        Ok(self.len)
    }
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut offset: u64, mut buf: &mut [u8]) -> Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset).map_err(map_io)?;
        if n == 0 {
            return Err(KvError::Corruption("unexpected EOF during seek_read".into()));
        }
        offset += n as u64;
        buf = &mut buf[n..];
    }
    Ok(())
}

#[cfg(unix)]
fn read_exact_at(file: &File, mut offset: u64, mut buf: &mut [u8]) -> Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = file.read_at(buf, offset).map_err(map_io)?;
        if n == 0 {
            return Err(KvError::Corruption("unexpected EOF during read_at".into()));
        }
        offset += n as u64;
        buf = &mut buf[n..];
    }
    Ok(())
}

impl FileSystem for StdFs {
    type Writable = StdWritableFile;
    type Readable = StdReadableFile;

    fn open_append(&self, name: &str) -> Result<Self::Writable> {
        let path = self.path_for(name)?;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(map_io)?;
        Ok(StdWritableFile { file })
    }

    fn create_new(&self, name: &str) -> Result<Self::Writable> {
        let path = self.path_for(name)?;
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .map_err(map_io)?;
        Ok(StdWritableFile { file })
    }

    fn open_read(&self, name: &str) -> Result<Self::Readable> {
        let path = self.path_for(name)?;
        let file = File::open(path).map_err(map_io)?;
        let len = file.metadata().map_err(map_io)?.len();
        Ok(StdReadableFile { file, len })
    }

    fn rename(&self, from: &str, to: &str) -> Result<()> {
        let from_path = self.path_for(from)?;
        let to_path = self.path_for(to)?;
        fs::rename(from_path, to_path).map_err(map_io)
    }

    fn remove(&self, name: &str) -> Result<()> {
        let path = self.path_for(name)?;
        fs::remove_file(path).map_err(map_io)
    }

    fn list_dir(&self) -> Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.root).map_err(map_io)? {
            let entry = entry.map_err(map_io)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| KvError::InvalidArgument("non-UTF8 filename in data dir".into()))?;
            names.push(name);
        }
        names.sort();
        Ok(names)
    }

    fn sync_dir(&self) -> Result<()> {
        #[cfg(unix)]
        {
            let dir = File::open(&self.root).map_err(map_io)?;
            dir.sync_all().map_err(map_io)?;
        }
        // Windows does not permit `sync_all()` on a directory handle opened via `File::open`.
        // File durability is guaranteed by `sync_data()` prior to rename; full directory
        // metadata durability on Windows relies on NTFS journaling.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use lsm_raft_core::env::SeededRng;
    use lsm_raft_core::storage::{LsmCore, LsmOptions};

    #[test]
    fn stdfs_lsm_end_to_end_smoke() {
        let dir = std::env::temp_dir().join(format!(
            "lsm-raft-kv-smoke-{}",
            StdClock.now_ms()
        ));
        let _ = fs::remove_dir_all(&dir);

        let fs = Arc::new(StdFs::open_dir(&dir).unwrap());
        let mut lsm = LsmCore::open(fs.clone(), SeededRng::from_seed_u64(1), LsmOptions::for_sim()).unwrap();
        lsm.put("k1", "v1").unwrap();
        lsm.put("k2", "v2").unwrap();
        lsm.force_freeze_memtable().unwrap();
        lsm.flush_next_immutable().unwrap();
        lsm.delete("k1").unwrap();

        // Phase 2 recovery smoke: reopen from disk and verify persistence + compaction.
        let mut lsm =
            LsmCore::open(fs.clone(), SeededRng::from_seed_u64(2), LsmOptions::for_sim()).unwrap();
        assert_eq!(lsm.get(b"k1").unwrap(), None);
        assert_eq!(lsm.get(b"k2").unwrap(), Some(Bytes::from("v2")));
        lsm.compact_forced_once(lsm.current_ts()).unwrap();
        assert_eq!(lsm.get(b"k2").unwrap(), Some(Bytes::from("v2")));
        drop(lsm);

        let lsm2 =
            LsmCore::open(fs.clone(), SeededRng::from_seed_u64(3), LsmOptions::for_sim()).unwrap();
        assert_eq!(lsm2.get(b"k1").unwrap(), None);
        assert_eq!(lsm2.get(b"k2").unwrap(), Some(Bytes::from("v2")));
        assert!(!fs.list_dir().unwrap().is_empty());

        drop(lsm2);
        let _ = fs::remove_dir_all(&dir);
    }
}
