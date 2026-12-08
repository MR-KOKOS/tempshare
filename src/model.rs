use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};
use uuid::Uuid;

pub const MAX_FILE_SIZE: u64 = 100 * 1024 * 1024;
pub const MAX_QUEUE: usize = 100;

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
pub enum State {
    Queued,
    Uploading,
    Uncertain,
    Uploaded,
    Signing,
    Ready,
    Deleting,
    Deleted,
    NeedsAttention,
    /// A delete failed or was interrupted. The file may still exist; only deleting again is offered.
    DeleteFailed,
}

impl State {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Queued => "Queued",
            Self::Uploading => "Uploading",
            Self::Uncertain => "Outcome uncertain",
            Self::Uploaded => "Uploaded · No link",
            Self::Signing => "Creating link",
            Self::Ready => "Link ready",
            Self::NeedsAttention => "Needs attention",
            Self::Deleting => "Deleting",
            Self::Deleted => "Deleted",
            Self::DeleteFailed => "Delete failed",
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Item {
    pub id: Uuid,
    pub source: PathBuf,
    pub name: String,
    pub size: u64,
    pub sha1: String,
    pub destination: String,
    pub bucket_id: String,
    pub bucket_name: String,
    pub version_id: Option<String>,
    pub duration_minutes: u32,
    pub state: State,
    pub generation: Option<Uuid>,
    #[serde(default)]
    pub pending_generation: Option<Uuid>,
    pub expires_at: Option<i64>,
    pub error: Option<String>,
    /// B2 holds nothing for this record and its source no longer matches: only removal helps.
    #[serde(default)]
    pub source_changed: bool,
    /// Uploaded version whose batch link creation was interrupted or stopped and can be resumed.
    #[serde(default)]
    pub pending_sign: bool,
}

impl Item {
    pub fn prepare(
        path: &Path,
        bucket_id: &str,
        bucket_name: &str,
        minutes: u32,
    ) -> Result<Self, String> {
        if !(1..=10080).contains(&minutes) {
            return Err("Duration must be between 1 minute and 7 days.".into());
        }
        let source = path
            .canonicalize()
            .map_err(|_| "The selected file is no longer available.")?;
        // The journal serializes the full canonical path as a Unicode string.
        if source.to_str().is_none() {
            return Err("The file path must contain valid Unicode.".into());
        }
        let metadata = source
            .metadata()
            .map_err(|_| "Cannot read the selected file.")?;
        if !metadata.is_file() || metadata.len() > MAX_FILE_SIZE {
            return Err("Choose regular files no larger than 100 MiB.".into());
        }
        let name = source
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
            .ok_or("The filename must contain valid Unicode.")?
            .to_owned();
        let id = Uuid::new_v4();
        let destination = format!("tempshare/{id}/{name}");
        if destination.len() > 900 {
            return Err("The filename is too long for sharing.".into());
        }
        let (size, sha1) = fingerprint(&source)?;
        Ok(Self {
            id,
            source,
            name,
            size,
            sha1,
            destination,
            bucket_id: bucket_id.into(),
            bucket_name: bucket_name.into(),
            version_id: None,
            duration_minutes: minutes,
            state: State::Queued,
            generation: None,
            pending_generation: None,
            expires_at: None,
            error: None,
            source_changed: false,
            pending_sign: false,
        })
    }
    pub fn unchanged(&self) -> Result<(), String> {
        let (size, hash) = fingerprint(&self.source)?;
        if size != self.size || hash != self.sha1 {
            return Err("The source changed. Add it as a new upload.".into());
        }
        Ok(())
    }

    /// True when the OS keychain was unavailable while this record still references a saved link.
    pub fn has_recoverable_key(&self) -> bool {
        self.state == State::Uploaded
            && (self.pending_generation.is_some() || self.generation.is_some())
    }
}

pub fn fingerprint(path: &Path) -> Result<(u64, String), String> {
    let mut file = File::open(path).map_err(|_| "Cannot open the source file.")?;
    if !file
        .metadata()
        .map_err(|_| "Cannot inspect source.")?
        .is_file()
    {
        return Err("Choose a regular file.".into());
    }
    let mut hash = Sha1::new();
    let mut size = 0;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|_| "Cannot read the source file.")?;
        if count == 0 {
            break;
        }
        size += count as u64;
        if size > MAX_FILE_SIZE {
            return Err("The file exceeds 100 MiB.".into());
        }
        hash.update(&buffer[..count]);
    }
    Ok((size, format!("{:x}", hash.finalize())))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn same_named_files_get_isolated_destinations_and_changes_are_rejected() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("--strange 雪.txt");
        std::fs::write(&file, "hello").unwrap();
        let a = Item::prepare(&file, "bucket-id", "shared-tmp", 60).unwrap();
        let b = Item::prepare(&file, "bucket-id", "shared-tmp", 60).unwrap();
        assert_ne!(a.destination, b.destination);
        assert_eq!(a.sha1, "aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d");
        std::fs::write(file, "changed").unwrap();
        assert!(a.unchanged().is_err());
    }
}
