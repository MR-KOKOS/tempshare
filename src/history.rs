use crate::model::Item;
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

const MAX_JOURNAL: u64 = 8 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
pub struct Journal {
    pub schema: u32,
    pub items: Vec<Item>,
    pub bucket_name: String,
}
impl Default for Journal {
    fn default() -> Self {
        Self {
            schema: 1,
            items: vec![],
            bucket_name: "shared-tmp".into(),
        }
    }
}

pub struct Store {
    directory: PathBuf,
    _lock: File,
}
impl Store {
    pub fn open(directory: PathBuf) -> Result<(Self, Journal), String> {
        fs::create_dir_all(&directory).map_err(|_| "Cannot create private app storage.")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
                .map_err(|_| "Cannot protect app storage.")?;
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("instance.lock"))
            .map_err(|_| "Cannot open application lock.")?;
        lock.try_lock_exclusive()
            .map_err(|_| "TempShare is already open, or its storage cannot be locked.")?;
        let path = directory.join("history.json");
        let journal = if path.exists() {
            read(&path)?
        } else {
            Journal::default()
        };
        Ok((
            Self {
                directory,
                _lock: lock,
            },
            journal,
        ))
    }
    pub fn save(&self, journal: &Journal) -> Result<(), String> {
        let bytes = serde_json::to_vec(journal).map_err(|_| "Cannot encode upload history.")?;
        if bytes.len() as u64 > MAX_JOURNAL {
            return Err(
                "History storage is full. Existing records were preserved. Moving history.json aside starts a new one; files on B2 stay, but TempShare no longer lists them (delete them in the Backblaze web console)."
                    .into(),
            );
        }
        let mut temporary = tempfile::NamedTempFile::new_in(&self.directory)
            .map_err(|_| "Cannot create history transaction.")?;
        temporary
            .write_all(&bytes)
            .and_then(|_| temporary.as_file().sync_all())
            .map_err(|_| "Cannot write upload history. Work stopped to preserve recovery state.")?;
        temporary
            .persist(self.directory.join("history.json"))
            .map_err(
                |_| "Cannot commit upload history. Work stopped to preserve recovery state.",
            )?;
        #[cfg(unix)]
        File::open(&self.directory)
            .and_then(|dir| dir.sync_all())
            .map_err(|_| "Cannot sync history directory.")?;
        Ok(())
    }
}
fn read(path: &Path) -> Result<Journal, String> {
    let metadata = path
        .metadata()
        .map_err(|_| "Cannot inspect upload history.")?;
    if metadata.len() > MAX_JOURNAL {
        return Err("History exceeds the safe size limit. Original data was preserved.".into());
    }
    let journal: Journal =
        serde_json::from_reader(File::open(path).map_err(|_| "Cannot open upload history.")?)
            .map_err(
                |_| "History is damaged. Original data was preserved; restore it before uploading.",
            )?;
    if journal.schema != 1 {
        return Err("History belongs to an unsupported TempShare version.".into());
    }
    Ok(journal)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn locks_and_atomically_reopens_history() {
        let dir = tempfile::tempdir().unwrap();
        let (store, mut journal) = Store::open(dir.path().into()).unwrap();
        assert!(Store::open(dir.path().into()).is_err());
        journal.bucket_name = "different-bucket".into();
        store.save(&journal).unwrap();
        drop(store);
        let (_, reopened) = Store::open(dir.path().into()).unwrap();
        assert_eq!(reopened.bucket_name, "different-bucket");
    }
    #[test]
    fn corrupt_history_is_preserved() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("history.json"), b"broken").unwrap();
        assert!(Store::open(dir.path().into()).is_err());
        assert_eq!(
            fs::read(dir.path().join("history.json")).unwrap(),
            b"broken"
        );
    }
}
