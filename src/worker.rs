use crate::{
    b2::{
        AUTH_REJECTED, B2, CancelControl, correct_saved_download_path, is_refusal, is_systemic,
        plain_cause, verify_content,
    },
    history::{Journal, Store},
    model::{Item, MAX_QUEUE, State},
    secrets::{self, Credentials, Link, Lookup},
};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
};
use uuid::Uuid;

pub enum Command {
    Connect {
        credentials: Option<Credentials>,
        bucket: String,
        remember: bool,
    },
    Upload {
        paths: Vec<PathBuf>,
        /// Previously uploaded items (same bucket) to sign together with this batch in Phase 2.
        resume: Vec<Uuid>,
        minutes: u32,
        /// The UI's stop epoch when the files were sent; handbacks carry it back.
        epoch: u64,
    },
    /// Check the remote result and finish the upload, signing for the given minutes.
    Retry(Uuid, u32),
    NewLink(Uuid, u32),
    /// Sign already-uploaded items together as a single batch without re-uploading.
    SignBatch {
        ids: Vec<Uuid>,
        minutes: u32,
        epoch: u64,
    },
    /// Clear persisted batch-signing intent without removing uploaded records from history.
    DismissPendingSign(Vec<Uuid>),
    /// Retry reading a saved link from the OS keychain without overwriting pending references.
    RecoverLink(Uuid),
    Delete(Uuid),
    /// Drop a record that never reached B2 (no remote version), without any network call.
    Forget(Uuid),
}

const STOPPED: &str = "Stopped.";
const KEYCHAIN_UNAVAILABLE: &str =
    "Keychain unavailable. Unlock it, then click to recover the saved link.";
const STOPPED_BEFORE_SIGN: &str =
    "Stopped before link creation. Use resume waiting or click a file to create a link.";

/// B2 account authorizations last 24 hours; renew well before that.
const SESSION_REFRESH_SECONDS: i64 = 20 * 3600;

pub enum Event {
    Items(Vec<Item>),
    BatchFile(Uuid),
    Link(Uuid, Link, bool),
    RemoveLink(Uuid),
    /// `(bucket_id, bucket_name)` when connected, `None` when disconnected.
    Connection(Option<(String, String)>),
    /// Whether a saved application key may exist in the OS credential store (`false` when
    /// confirmed missing or removed).
    SavedKey(bool),
    Busy(bool),
    /// Information, such as how a connection's key was stored.
    Message(String),
    /// What went wrong in the command that just ran.
    Error(String),
    /// Upload paths the worker did not start; they go back to the waiting queue. `true`
    /// pauses the queue (B2 or the network failed) until the user retries. The epoch is the
    /// command's: after a `stop` the UI discards such a late handback.
    Requeue(Vec<PathBuf>, bool, u64),
    /// A systemic outage or auth rejection interrupted a batch for this stop epoch (`pause` =
    /// true pauses waiting uploads; false indicates auth rejection awaiting reconnect). `ids`
    /// are exactly the batch's uploaded files left without a link, so only they resume.
    BatchInterrupted {
        pause: bool,
        epoch: u64,
        ids: Vec<Uuid>,
    },
    Fatal(String),
}

pub struct Handle {
    pub commands: Option<SyncSender<Command>>,
    pub events: Receiver<Event>,
    pub cancel: Arc<CancelControl>,
    pub progress: Arc<AtomicU64>,
    /// Files of the running upload batch that have not started yet.
    pub pending: Arc<AtomicUsize>,
    pub finished: Arc<AtomicBool>,
}

pub fn start(store: Store, journal: Journal, wake: impl Fn() + Send + Sync + 'static) -> Handle {
    let (commands, receiver) = mpsc::sync_channel(8);
    let (sender, events) = mpsc::sync_channel(128);
    let cancel = Arc::new(CancelControl::default());
    let progress = Arc::new(AtomicU64::new(0));
    let pending = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicBool::new(false));
    let (worker_cancel, worker_progress, worker_pending, worker_finished) = (
        cancel.clone(),
        progress.clone(),
        pending.clone(),
        finished.clone(),
    );
    std::thread::spawn(move || {
        let mut worker = Worker {
            store,
            journal,
            sender,
            wake: Box::new(wake),
            cancel: worker_cancel,
            progress: worker_progress,
            pending: worker_pending,
            upload_started: false,
            remote_empty: false,
            b2: None,
            session: None,
            links: HashMap::new(),
            storage_failed: false,
        };
        worker.restore();
        worker.emit(Event::Busy(false));
        while let Ok(command) = receiver.recv() {
            worker.progress.store(0, Ordering::Relaxed);
            worker.emit(Event::Busy(true));
            if worker.storage_failed {
                worker.emit(Event::Fatal(
                    "Storage failed. Restart after repairing application storage.".into(),
                ));
            } else if let Err(error) = worker.execute(command) {
                if error.contains(AUTH_REJECTED) {
                    worker.drop_session();
                }
                worker.emit(Event::Error(error));
            }
            worker.pending.store(0, Ordering::Relaxed);
            worker.emit(Event::Busy(false));
        }
        worker_finished.store(true, Ordering::Release);
        (worker.wake)();
    });
    Handle {
        commands: Some(commands),
        events,
        cancel,
        progress,
        pending,
        finished,
    }
}

struct Worker {
    store: Store,
    journal: Journal,
    sender: SyncSender<Event>,
    wake: Box<dyn Fn() + Send + Sync>,
    cancel: Arc<CancelControl>,
    progress: Arc<AtomicU64>,
    pending: Arc<AtomicUsize>,
    /// Set once the current file's bytes start going out; until then nothing reached B2.
    upload_started: bool,
    /// The current file's version listing came back empty during this attempt.
    remote_empty: bool,
    b2: Option<B2>,
    /// The key used for the current connection (memory only) and when B2 authorized it.
    session: Option<(Credentials, String, i64)>,
    links: HashMap<Uuid, Link>,
    storage_failed: bool,
}

impl Worker {
    fn emit(&self, event: Event) {
        (self.wake)();
        let _ = self.sender.send(event);
        (self.wake)();
    }

    fn drop_session(&mut self) {
        self.b2 = None;
        self.session = None;
        self.emit(Event::Connection(None));
    }

    /// Re-authorizes with the remembered key before B2's 24-hour token expires.
    fn refresh(&mut self) -> Result<(), String> {
        self.refresh_with(B2::connect)
    }

    fn refresh_with(
        &mut self,
        connect: impl FnOnce(&Credentials, &str, &CancelControl) -> Result<B2, String>,
    ) -> Result<(), String> {
        let Some((credentials, bucket, since)) = self.session.clone() else {
            return Ok(());
        };
        if chrono::Utc::now().timestamp() - since < SESSION_REFRESH_SECONDS {
            return Ok(());
        }
        match connect(&credentials, &bucket, &self.cancel) {
            Ok(connection)
                if self.b2.as_ref().is_none_or(|previous| {
                    previous.bucket.bucket_id != connection.bucket.bucket_id
                        || previous.bucket.bucket_name != connection.bucket.bucket_name
                }) =>
            {
                self.drop_session();
                Err("The B2 bucket changed during sign-in renewal. Reconnect to check the destination.".into())
            }
            Ok(connection) => {
                self.b2 = Some(connection);
                self.session = Some((credentials, bucket, chrono::Utc::now().timestamp()));
                Ok(())
            }
            Err(_) if self.cancel.is_cancelled() => Err(STOPPED.into()),
            Err(error) => {
                self.drop_session();
                Err(format!(
                    "The B2 sign-in expired and renewing it failed: {error}"
                ))
            }
        }
    }

    fn commit(&mut self, item: Item) -> Result<(), String> {
        self.commit_batch(|items| {
            if let Some(existing) = items.iter_mut().find(|v| v.id == item.id) {
                *existing = item;
            } else {
                items.push(item);
            }
        })
    }

    /// Persists multiple item updates in a single atomic journal transaction and emits one
    /// history snapshot (S2-3).
    fn commit_batch(&mut self, update: impl FnOnce(&mut Vec<Item>)) -> Result<(), String> {
        let mut next = self.journal.clone();
        update(&mut next.items);
        prune_deleted(&mut next.items);
        if let Err(error) = self.store.save(&next) {
            self.storage_failed = true;
            self.emit(Event::Fatal(error.clone()));
            return Err(error);
        }
        self.journal = next;
        self.emit(Event::Items(self.journal.items.clone()));
        Ok(())
    }

    fn restore(&mut self) {
        let mut next = self.journal.clone();
        let mut recovered = Vec::new();
        for item in &mut next.items {
            if let Some(link) = recover_item(item, |id| secrets::lookup(&format!("link-{id}"))) {
                recovered.push((item.id, link));
            }
        }
        if serde_json::to_vec(&next).ok() != serde_json::to_vec(&self.journal).ok()
            && let Err(error) = self.store.save(&next)
        {
            self.storage_failed = true;
            self.emit(Event::Fatal(error));
            return;
        }
        self.journal = next;
        for (id, link) in recovered {
            self.links.insert(id, link.clone());
            self.emit(Event::Link(id, link, true));
        }
        self.emit(Event::Items(self.journal.items.clone()));
    }

    fn execute(&mut self, command: Command) -> Result<(), String> {
        if !matches!(
            command,
            Command::Connect { .. }
                | Command::Forget(_)
                | Command::RecoverLink(_)
                | Command::DismissPendingSign(_)
                | Command::Upload { .. }
                | Command::SignBatch { .. }
        ) {
            self.refresh()?;
        }
        match command {
            Command::Connect {
                credentials,
                bucket,
                remember,
            } => {
                self.b2 = None;
                self.session = None;
                self.emit(Event::Connection(None));
                let credentials = match credentials {
                    Some(c) => c,
                    None => match secrets::lookup("credentials") {
                        Lookup::Found(c) => {
                            self.emit(Event::SavedKey(true));
                            c
                        }
                        Lookup::Missing => {
                            self.emit(Event::SavedKey(false));
                            return Err(
                                "Enter your B2 application key. No saved credentials are available."
                                    .into(),
                            );
                        }
                        Lookup::Unavailable => {
                            self.emit(Event::SavedKey(true));
                            return Err(
                                "Could not access your OS credential store. Unlock your keychain or enter your B2 application key."
                                    .into(),
                            );
                        }
                    },
                };
                let connection = B2::connect(&credentials, bucket.trim(), &self.cancel)?;
                let mut journal = self.journal.clone();
                journal.bucket_name = connection.bucket.bucket_name.clone();
                self.store
                    .save(&journal)
                    .inspect_err(|_| self.storage_failed = true)?;
                self.journal = journal;
                let (persistence_message, saved_key) = if remember {
                    if secrets::put("credentials", &credentials).is_ok() {
                        (
                            "Connected. Application key saved in your OS credential store.",
                            true,
                        )
                    } else {
                        (
                            "Connected for this session. Secure storage could not be verified; a key may remain in the OS credential store.",
                            true,
                        )
                    }
                } else if secrets::remove("credentials").is_ok() {
                    (
                        "Connected for this session. No application key is saved.",
                        false,
                    )
                } else {
                    (
                        "Connected for this session, but the previous saved key could not be removed. Remove it in your OS credential manager.",
                        true,
                    )
                };
                self.emit(Event::SavedKey(saved_key));
                self.emit(Event::Connection(Some((
                    connection.bucket.bucket_id.clone(),
                    connection.bucket.bucket_name.clone(),
                ))));
                self.emit(Event::Message(persistence_message.into()));
                self.session = Some((
                    credentials,
                    bucket.trim().to_owned(),
                    chrono::Utc::now().timestamp(),
                ));
                self.b2 = Some(connection);
                Ok(())
            }
            Command::Upload {
                paths,
                resume,
                minutes,
                epoch,
            } => {
                if paths.is_empty() || paths.len() > MAX_QUEUE {
                    return Err("Select between 1 and 100 files.".into());
                }
                // Until a file is recorded, the worker owns only its path: any reason not to
                // start hands the paths back to the waiting queue instead of dropping them.
                self.pending.store(paths.len(), Ordering::Relaxed);
                if let Err(error) = self.refresh() {
                    if error == STOPPED {
                        return Err(format!("Stopped; {} not started.", paths.len()));
                    }
                    self.emit(Event::Requeue(paths, false, epoch));
                    self.interrupted_before_start(&resume, epoch);
                    return Err(format!("{error} The files wait for a new connection."));
                }
                let Some(b2) = self.b2.as_ref() else {
                    self.emit(Event::Requeue(paths, false, epoch));
                    self.interrupted_before_start(&resume, epoch);
                    return Err(
                        "Connect to your private bucket first. The files are waiting.".into(),
                    );
                };
                let (bucket_id, bucket_name) =
                    (b2.bucket.bucket_id.clone(), b2.bucket.bucket_name.clone());
                // Include matching-bucket resumed uploads so Phase 2 signs old and new files
                // together and one clipboard copy holds every link (O2-1, S1-2).
                let mut ready_to_sign: Vec<(Uuid, String)> = resume
                    .into_iter()
                    .filter_map(|id| {
                        let item = self.find(id).ok()?;
                        (item.state == State::Uploaded
                            && item.version_id.is_some()
                            && item.bucket_id == bucket_id
                            && item.bucket_name == bucket_name)
                            .then_some((id, item.name))
                    })
                    .collect();
                // Phase 1: transfer each file durably into B2. Signing happens in Phase 2 so
                // short TTLs (e.g. 5 min) do not expire on early files while later files upload.
                let mut batch = Batch {
                    total: paths.len() + ready_to_sign.len(),
                    ..Batch::default()
                };
                let mut phase1_systemic: Option<(String, bool)> = None;
                for (index, path) in paths.iter().enumerate() {
                    if self.cancel.is_cancelled() {
                        batch.stopped = true;
                        batch.not_started = paths.len() - index;
                        break;
                    }
                    if self.storage_failed {
                        self.emit(Event::Requeue(paths[index..].to_vec(), true, epoch));
                        break;
                    }
                    self.pending
                        .store(paths.len() - index - 1, Ordering::Relaxed);
                    let name = path
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_else(|| path.to_string_lossy().into_owned());
                    let item = match Item::prepare(path, &bucket_id, &bucket_name, minutes) {
                        Ok(item) => item,
                        Err(error) => {
                            batch.failures.push(format!("{name}: {error}"));
                            continue;
                        }
                    };
                    self.emit(Event::BatchFile(item.id));
                    if let Err(error) = self.commit(item.clone()) {
                        self.emit(Event::Requeue(paths[index..].to_vec(), true, epoch));
                        return Err(error);
                    }
                    let id = item.id;
                    self.upload_started = false;
                    let Err(error) = self.upload_only(item, true) else {
                        ready_to_sign.push((id, name));
                        continue;
                    };
                    if !is_systemic(&error) {
                        batch.failures.push(format!("{name}: {error}"));
                        continue;
                    }
                    // Hand this file back too only if its record proves nothing reached B2.
                    let unsent = self.find(id).is_ok_and(|record| {
                        record.version_id.is_none() && record.state == State::NeedsAttention
                    });
                    let first_back = if unsent {
                        if let Ok(mut record) = self.find(id) {
                            record.state = State::Deleted;
                            let _ = self.commit(record);
                        }
                        batch.cause = Some(plain_cause(&error));
                        index
                    } else {
                        batch.failures.push(format!("{name}: {error}"));
                        index + 1
                    };
                    let rest = paths[first_back..].to_vec();
                    if self.cancel.is_cancelled() {
                        batch.stopped = true;
                        batch.not_started = rest.len();
                        break;
                    }
                    let rejected = error.contains(AUTH_REJECTED);
                    batch.requeued = rest.len();
                    batch.rejected = rejected;
                    if !rest.is_empty() {
                        self.emit(Event::Requeue(rest, !rejected, epoch));
                    }
                    if rejected {
                        self.drop_session();
                    }
                    phase1_systemic = Some((plain_cause(&error), rejected));
                    break;
                }
                // Phase 2: sign all uploaded files together right before copying, so their
                // TTLs all begin at the end of the transfer phase.
                self.sign_batch(
                    ready_to_sign,
                    Some(minutes),
                    &mut batch,
                    phase1_systemic,
                    epoch,
                );
                self.pending.store(0, Ordering::Relaxed);
                match batch.summary() {
                    Some(summary) => Err(summary),
                    None => Ok(()),
                }
            }
            Command::SignBatch {
                ids,
                minutes,
                epoch,
            } => {
                if !(1..=10080).contains(&minutes) {
                    return Err("Choose a duration from 1 minute to 7 days.".into());
                }
                if let Err(error) = self.refresh() {
                    if error == STOPPED {
                        return Err("Stopped before link creation.".into());
                    }
                    // Keep the requested resume alive across reconnect (S3-1).
                    self.interrupted_before_start(&ids, epoch);
                    return Err(format!("{error} Uploaded files wait for a new connection."));
                }
                let Some(b2) = self.b2.as_ref() else {
                    self.interrupted_before_start(&ids, epoch);
                    return Err(
                        "Connect to your private bucket first. Uploaded files wait for links."
                            .into(),
                    );
                };
                let (bucket_id, bucket_name) =
                    (b2.bucket.bucket_id.clone(), b2.bucket.bucket_name.clone());
                let mut ready: Vec<(Uuid, String)> = Vec::new();
                let mut wrong_bucket: Option<String> = None;
                for id in ids {
                    let Ok(item) = self.find(id) else {
                        continue;
                    };
                    if item.state != State::Uploaded || item.version_id.is_none() {
                        continue;
                    }
                    if item.bucket_id == bucket_id && item.bucket_name == bucket_name {
                        ready.push((id, item.name));
                    } else if wrong_bucket.is_none() {
                        wrong_bucket = Some(item.bucket_name);
                    }
                }
                if ready.is_empty() {
                    if let Some(other) = wrong_bucket {
                        return Err(format!(
                            "Connect to bucket '{other}' to create links for those uploaded files."
                        ));
                    }
                    return Ok(());
                }
                let mut batch = Batch {
                    total: ready.len(),
                    ..Batch::default()
                };
                self.sign_batch(ready, Some(minutes), &mut batch, None, epoch);
                match batch.summary() {
                    Some(summary) => Err(summary),
                    None => Ok(()),
                }
            }
            Command::DismissPendingSign(ids) => {
                if ids.is_empty() {
                    return Ok(());
                }
                self.commit_batch(|items| {
                    for item in items.iter_mut() {
                        if ids.contains(&item.id) {
                            item.pending_sign = false;
                        }
                    }
                })
            }
            Command::RecoverLink(id) => {
                let mut item = self.find(id)?;
                if !item.has_recoverable_key() {
                    return Ok(());
                }
                self.recover_link_in_app(&mut item, |gen_id| {
                    secrets::lookup(&format!("link-{gen_id}"))
                })
            }
            Command::Retry(id, minutes) => {
                if !(1..=10080).contains(&minutes) {
                    return Err("Choose a duration from 1 minute to 7 days.".into());
                }
                let mut item = self.find(id)?;
                item.duration_minutes = minutes;
                self.process(item, false)
            }
            Command::Forget(id) => {
                let mut item = self.find(id)?;
                if item.version_id.is_some()
                    || !matches!(item.state, State::Queued | State::NeedsAttention)
                {
                    return Err("Only files that never reached B2 can be removed locally.".into());
                }
                item.state = State::Deleted;
                self.commit(item)
            }
            Command::NewLink(id, minutes) => {
                if !(1..=10080).contains(&minutes) {
                    return Err("Choose a duration from 1 minute to 7 days.".into());
                }
                let mut item = self.find(id)?;
                if matches!(item.state, State::Deleted | State::DeleteFailed) {
                    return Err(
                        "The file was deleted or is being deleted. Delete it again to finish."
                            .into(),
                    );
                }
                item.duration_minutes = minutes;
                self.sign(item)
            }
            Command::Delete(id) => {
                let mut item = self.find(id)?;
                if item.state == State::Deleted {
                    return Ok(());
                }
                if item.version_id.is_none() {
                    return Err("Check the remote result before deleting this file.".into());
                }
                let Some(b2) = self.b2.as_ref() else {
                    return Err("Connect to the original bucket first.".into());
                };
                if b2.bucket.bucket_id != item.bucket_id
                    || b2.bucket.bucket_name != item.bucket_name
                {
                    return Err(format!(
                        "Connect to bucket '{}' to delete this file.",
                        item.bucket_name
                    ));
                }
                item.state = State::Deleting;
                item.pending_sign = false;
                item.error = None;
                self.commit(item.clone())?;
                let b2 = self
                    .b2
                    .as_ref()
                    .ok_or("Connect to the original bucket first.")?;
                match b2.delete(&item, &self.cancel) {
                    Ok(()) => {
                        item.state = State::Deleted;
                        self.commit(item.clone())?;
                        self.links.remove(&id);
                        self.emit(Event::RemoveLink(id));
                        if let Some(generation) = item.generation {
                            let _ = secrets::remove(&format!("link-{generation}"));
                        }
                        if let Some(pending) = item.pending_generation {
                            let _ = secrets::remove(&format!("link-{pending}"));
                        }
                        Ok(())
                    }
                    Err(error) => {
                        item.state = State::DeleteFailed;
                        item.error = Some(error.clone());
                        self.commit(item)?;
                        Err(error)
                    }
                }
            }
        }
    }

    fn find(&self, id: Uuid) -> Result<Item, String> {
        self.journal
            .items
            .iter()
            .find(|i| i.id == id)
            .cloned()
            .ok_or_else(|| "Upload record not found.".into())
    }

    /// Uploads (if needed) and records `State::Uploaded`, leaving signing to the caller.
    fn upload_only(&mut self, mut item: Item, fresh: bool) -> Result<Item, String> {
        if matches!(item.state, State::Deleted | State::DeleteFailed) {
            return Err(
                "The file was deleted or is being deleted. Delete it again to finish.".into(),
            );
        }
        self.upload_started = false;
        self.remote_empty = false;
        let result = self.transfer(&mut item, fresh);
        if let Err(error) = result {
            // Known to hold nothing on B2: a new record that never started sending, or an
            // empty listing followed by no upload or by a definitive refusal. Such a record
            // can be removed locally; anything else might be stored and stays Uncertain.
            let nothing_sent = item.version_id.is_none()
                && (fresh || self.remote_empty)
                && (!self.upload_started || is_refusal(&error));
            if item.state != State::NeedsAttention {
                item.state = if nothing_sent {
                    State::NeedsAttention
                } else {
                    State::Uncertain
                };
            }
            item.error = Some(error.clone());
            self.commit(item)?;
            return Err(error);
        }
        Ok(item)
    }

    /// Uploads (if needed) and signs. `fresh` means the item was prepared (hashed) just now,
    /// so the source is not read a second time.
    fn process(&mut self, item: Item, fresh: bool) -> Result<(), String> {
        let item = self.upload_only(item, fresh)?;
        self.sign(item)
    }

    fn transfer(&mut self, item: &mut Item, fresh: bool) -> Result<(), String> {
        let b2 = self.b2.as_ref().ok_or("Connect to your bucket first.")?;
        let versions = b2.versions(item, &self.cancel)?;
        if versions.len() > 1 {
            return Err("Multiple versions exist. No overwrite was attempted.".into());
        }
        if let Some(version) = versions.first() {
            verify_content(item, version)?;
            if item
                .version_id
                .as_ref()
                .is_some_and(|id| id != &version.file_id)
            {
                return Err("The remote version changed. No changes were made.".into());
            }
            item.version_id = Some(version.file_id.clone());
        } else {
            self.remote_empty = true;
            if item.version_id.is_some() {
                return Err("The previously uploaded version is missing. Add the file again to start a fresh share.".into());
            }
            if !fresh && item.unchanged().is_err() {
                // Nothing is on B2 and the source no longer matches: only removal makes sense.
                item.state = State::NeedsAttention;
                item.source_changed = true;
                return Err(
                    "The file changed or moved after it was added. Remove it and drop it again."
                        .into(),
                );
            }
            item.state = State::Uploading;
            item.error = None;
            self.commit(item.clone())?;
            self.progress.store(0, Ordering::Relaxed);
            self.upload_started = true;
            let b2 = self.b2.as_ref().ok_or("Connect first.")?;
            let version = b2.upload(item, self.progress.clone(), &self.cancel)?;
            item.version_id = Some(version.file_id);
        }
        item.state = State::Uploaded;
        item.pending_sign = true;
        item.error = None;
        self.commit(item.clone())
    }

    /// Clears `pending_sign` when a non-systemic, non-cancelled error occurs on the item's own
    /// bucket so a permanently un-signable row does not lock the drop zone into batch-sign (N3-1).
    fn clear_pending_sign_if_terminal(&self, item: &mut Item, error: &str) {
        let same_bucket = self.b2.as_ref().is_some_and(|b2| {
            b2.bucket.bucket_id == item.bucket_id && b2.bucket.bucket_name == item.bucket_name
        });
        if same_bucket && !is_systemic(error) && !self.cancel.is_cancelled() {
            item.pending_sign = false;
        }
    }

    /// Confirms the recorded version is the only one before a link is signed for it.
    fn check_signable(&self, item: &Item) -> Result<(), String> {
        let b2 = self
            .b2
            .as_ref()
            .ok_or("Connect to the original bucket first.")?;
        let versions = b2.versions(item, &self.cancel)?;
        if versions.len() != 1 {
            return Err("A unique uploaded version is required before creating a link.".into());
        }
        verify_content(item, &versions[0])?;
        if item.version_id.as_deref() != Some(&versions[0].file_id) {
            return Err("The remote version no longer matches this record.".into());
        }
        Ok(())
    }

    fn sign(&mut self, mut item: Item) -> Result<(), String> {
        if let Err(error) = self.check_signable(&item) {
            // Keep the reason on the row; the state (and any older link) is unchanged.
            self.clear_pending_sign_if_terminal(&mut item, &error);
            item.error = Some(error.clone());
            self.commit(item)?;
            return Err(error);
        }
        let previous_generation = item.generation;
        let generation = Uuid::new_v4();
        item.pending_generation = Some(generation);
        item.state = State::Signing;
        item.error = None;
        self.commit(item.clone())?;
        let b2 = self.b2.as_ref().ok_or("Connect first.")?;
        match b2.link(&item, &self.cancel) {
            Ok(link) => {
                let persistent = secrets::put(&format!("link-{generation}"), &link).is_ok();
                item.generation = Some(generation);
                item.pending_generation = None;
                item.pending_sign = false;
                item.expires_at = Some(link.expires_at);
                item.state = State::Ready;
                self.commit(item.clone())?;
                self.links.insert(item.id, link.clone());
                self.emit(Event::Link(item.id, link, persistent));
                if let Some(old) = previous_generation {
                    let _ = secrets::remove(&format!("link-{old}"));
                }
                Ok(())
            }
            Err(error) => {
                item.pending_generation = None;
                item.state = if self
                    .links
                    .get(&item.id)
                    .is_some_and(|link| link.expires_at > chrono::Utc::now().timestamp())
                {
                    State::Ready
                } else {
                    State::Uploaded
                };
                self.clear_pending_sign_if_terminal(&mut item, &error);
                item.error = Some(error.clone());
                self.commit(item)?;
                Err(error)
            }
        }
    }
    /// A command could not start because the session is gone: the uploaded files it was asked
    /// to link stay scoped for resume on reconnect (S3-1, S4-2).
    fn interrupted_before_start(&self, ids: &[Uuid], epoch: u64) {
        if !ids.is_empty() {
            self.emit(Event::BatchInterrupted {
                pause: false,
                epoch,
                ids: ids.to_vec(),
            });
        }
    }

    /// Signs uploaded files together; skips doomed B2 calls if Phase 1 hit a systemic error,
    /// persists `pending_sign` and failure reasons in ONE journal transaction (S1-2, S2-3), and
    /// pauses automatic queue draining ONLY on systemic outages (never on Stop, S2-2).
    fn sign_batch(
        &mut self,
        ready_to_sign: Vec<(Uuid, String)>,
        minutes: Option<u32>,
        batch: &mut Batch,
        phase1_systemic: Option<(String, bool)>,
        epoch: u64,
    ) {
        if ready_to_sign.is_empty() {
            return;
        }
        let mark_remaining = |worker: &mut Self,
                              failed_id: Option<Uuid>,
                              unvisited: &[(Uuid, String)],
                              reason: &str|
         -> usize {
            if worker.storage_failed {
                return failed_id.is_some() as usize + unvisited.len();
            }
            let unvisited_ids: Vec<Uuid> = unvisited.iter().map(|(id, _)| *id).collect();
            let _ = worker.commit_batch(|items| {
                for record in items.iter_mut() {
                    if failed_id == Some(record.id) && record.state == State::Uploaded {
                        record.pending_sign = true;
                    } else if unvisited_ids.contains(&record.id) && record.state == State::Uploaded
                    {
                        record.pending_sign = true;
                        record.error = Some(reason.to_owned());
                    }
                }
            });
            failed_id.is_some() as usize + unvisited.len()
        };
        if let Some((cause, rejected)) = phase1_systemic {
            batch.unsigned = mark_remaining(self, None, &ready_to_sign, &cause);
            self.emit(Event::BatchInterrupted {
                pause: !rejected,
                epoch,
                ids: ready_to_sign.iter().map(|(id, _)| *id).collect(),
            });
            return;
        }
        if self.cancel.is_cancelled() {
            batch.stopped = true;
            batch.unsigned = mark_remaining(self, None, &ready_to_sign, STOPPED_BEFORE_SIGN);
            return;
        }
        for (idx, (id, name)) in ready_to_sign.iter().enumerate() {
            if self.cancel.is_cancelled() {
                batch.stopped = true;
                batch.unsigned =
                    mark_remaining(self, None, &ready_to_sign[idx..], STOPPED_BEFORE_SIGN);
                break;
            }
            if self.storage_failed || self.b2.is_none() {
                batch.unsigned = mark_remaining(
                    self,
                    None,
                    &ready_to_sign[idx..],
                    "Connect to your bucket to create a link.",
                );
                break;
            }
            let Ok(mut item) = self.find(*id) else {
                continue;
            };
            if let Some(m) = minutes {
                item.duration_minutes = m;
            }
            match self.sign(item) {
                Ok(()) => batch.shared += 1,
                Err(error) => {
                    batch.failures.push(format!("{name}: {error}"));
                    if self.cancel.is_cancelled() {
                        batch.stopped = true;
                        batch.unsigned = mark_remaining(
                            self,
                            Some(*id),
                            &ready_to_sign[idx + 1..],
                            STOPPED_BEFORE_SIGN,
                        );
                        break;
                    }
                    if error.contains(AUTH_REJECTED) {
                        self.drop_session();
                        batch.rejected = true;
                        let cause = plain_cause(&error);
                        batch.unsigned =
                            mark_remaining(self, Some(*id), &ready_to_sign[idx + 1..], &cause);
                        self.emit(Event::BatchInterrupted {
                            pause: false,
                            epoch,
                            ids: ready_to_sign[idx..].iter().map(|(id, _)| *id).collect(),
                        });
                        break;
                    }
                    if is_systemic(&error) {
                        let cause = plain_cause(&error);
                        batch.unsigned =
                            mark_remaining(self, Some(*id), &ready_to_sign[idx + 1..], &cause);
                        self.emit(Event::BatchInterrupted {
                            pause: true,
                            epoch,
                            ids: ready_to_sign[idx..].iter().map(|(id, _)| *id).collect(),
                        });
                        break;
                    }
                }
            }
        }
    }

    fn recover_link_in_app(
        &mut self,
        item: &mut Item,
        fetch: impl FnMut(Uuid) -> Lookup<Link>,
    ) -> Result<(), String> {
        match recover_saved_link(item, fetch) {
            RecoverOutcome::Live(link) => {
                self.commit(item.clone())?;
                self.links.insert(item.id, link.clone());
                self.emit(Event::Link(item.id, link, true));
                Ok(())
            }
            RecoverOutcome::Expired => {
                self.commit(item.clone())?;
                Err("Saved link expired. Click again to create a new link.".into())
            }
            RecoverOutcome::Unavailable => {
                self.commit(item.clone())?;
                Err("Keychain is still unavailable. Unlock it and click the file again.".into())
            }
            RecoverOutcome::Missing => {
                self.commit(item.clone())?;
                Err("Saved link not found in keychain. Click again to create a new link.".into())
            }
        }
    }
}

enum RecoverOutcome {
    Live(Link),
    Expired,
    Unavailable,
    Missing,
}

fn recovered_link(item: &Item, mut link: Link) -> RecoverOutcome {
    if link.valid_at(chrono::Utc::now().timestamp()) {
        correct_saved_download_path(item, &mut link.url);
        RecoverOutcome::Live(link)
    } else {
        RecoverOutcome::Expired
    }
}

fn recover_saved_link(
    item: &mut Item,
    mut fetch: impl FnMut(Uuid) -> Lookup<Link>,
) -> RecoverOutcome {
    let was_signing = item.state == State::Signing;
    let mut interrupted = false;
    if let Some(pending) = item.pending_generation {
        match fetch(pending) {
            Lookup::Found(link) => {
                item.generation = Some(pending);
                item.pending_generation = None;
                item.pending_sign = false;
                item.state = State::Ready;
                item.expires_at = Some(link.expires_at);
                item.error = None;
                return recovered_link(item, link);
            }
            Lookup::Unavailable => {
                // Keep pending_generation intact so unlocking the keychain can still recover
                // it without leaving the row stuck in Signing or blocking deletion.
                item.state = State::Uploaded;
                item.error = Some(KEYCHAIN_UNAVAILABLE.into());
                return RecoverOutcome::Unavailable;
            }
            Lookup::Missing => {
                item.pending_generation = None;
                interrupted = was_signing;
            }
        }
    } else if was_signing {
        interrupted = true;
    }

    if let Some(generation) = item.generation {
        match fetch(generation) {
            Lookup::Found(link) => {
                item.expires_at = Some(link.expires_at);
                if matches!(item.state, State::Signing | State::Uploaded | State::Ready) {
                    item.state = State::Ready;
                    item.pending_sign = false;
                }
                item.error = if interrupted {
                    Some(
                        "Link creation was interrupted. The previous link was retained if available."
                            .into(),
                    )
                } else {
                    None
                };
                return recovered_link(item, link);
            }
            Lookup::Unavailable => {
                // Keep generation intact and avoid falsely labelling a locked live link "expired".
                item.state = State::Uploaded;
                item.error = Some(KEYCHAIN_UNAVAILABLE.into());
                return RecoverOutcome::Unavailable;
            }
            Lookup::Missing => {
                item.generation = None;
            }
        }
    }
    if matches!(item.state, State::Ready | State::Signing) {
        item.state = State::Uploaded;
        item.error = Some("Saved link unavailable. Create a new link explicitly.".into());
    } else if item.state == State::Uploaded {
        item.error = Some("Saved link unavailable. Create a new link explicitly.".into());
    }
    RecoverOutcome::Missing
}

fn recover_item(item: &mut Item, fetch: impl FnMut(Uuid) -> Lookup<Link>) -> Option<Link> {
    match item.state {
        State::Uploading => {
            item.state = State::Uncertain;
            item.error = Some(
                "The previous upload was interrupted. Retry to check its remote result.".into(),
            );
        }
        State::Deleting => {
            item.state = State::DeleteFailed;
            item.error =
                Some("The previous delete was interrupted. Delete again to finish.".into());
        }
        State::Queued => {
            item.state = State::NeedsAttention;
            item.error = Some("Not started before TempShare closed. Click to upload.".into());
        }
        _ => {}
    }
    // Only shareable states participate in saved-link recovery; Deleting, DeleteFailed,
    // Deleted, Uncertain, and NeedsAttention must never be turned back into shareable rows
    // or have their failure notice wiped (S2-1, N2-1).
    if !matches!(item.state, State::Ready | State::Signing | State::Uploaded) {
        return None;
    }
    if item.pending_generation.is_none()
        && item.generation.is_none()
        && !matches!(item.state, State::Ready | State::Signing)
    {
        return None;
    }
    match recover_saved_link(item, fetch) {
        RecoverOutcome::Live(link) => Some(link),
        _ => None,
    }
}

/// Deleted records only document the past; keep the newest few so history stays small.
const KEEP_DELETED: usize = 500;

fn prune_deleted(items: &mut Vec<Item>) {
    let deleted = items.iter().filter(|i| i.state == State::Deleted).count();
    let mut excess = deleted.saturating_sub(KEEP_DELETED);
    items.retain(|i| {
        if excess > 0 && i.state == State::Deleted {
            excess -= 1;
            false
        } else {
            true
        }
    });
}

/// The outcome of one upload batch.
#[derive(Default)]
struct Batch {
    total: usize,
    shared: usize,
    failures: Vec<String>,
    stopped: bool,
    not_started: usize,
    requeued: usize,
    /// Uploaded items still needing links after an outage, rejection, or stop.
    unsigned: usize,
    /// The handback was caused by a rejected key (offline) rather than an outage (paused).
    rejected: bool,
    /// The systemic error, when the failing file itself was handed back.
    cause: Option<String>,
}

impl Batch {
    /// `None` when every file was shared; otherwise full sentences, counts first.
    fn summary(&self) -> Option<String> {
        if self.failures.is_empty()
            && !self.stopped
            && self.requeued == 0
            && self.unsigned == 0
            && self.cause.is_none()
        {
            return None;
        }
        let mut parts = Vec::new();
        if self.total > 1 {
            parts.push(format!("{} of {} shared.", self.shared, self.total));
        }
        if self.stopped {
            parts.push(match self.not_started {
                0 => "Stopped.".to_owned(),
                n => format!("Stopped; {n} not started."),
            });
        }
        if self.unsigned > 0 {
            let files = if self.unsigned == 1 {
                "1 uploaded without a link".to_owned()
            } else {
                format!("{} uploaded without a link", self.unsigned)
            };
            parts.push(if self.rejected {
                format!("{files}; connect to create links.")
            } else {
                format!("{files}; use resume waiting to create links.")
            });
        }
        if self.requeued > 0 {
            let files = if self.requeued == 1 {
                "1 file waits".to_owned()
            } else {
                format!("{} files wait", self.requeued)
            };
            parts.push(if self.rejected {
                format!("The key was rejected; {files} for a new connection.")
            } else {
                format!("{files}; use resume waiting to retry.")
            });
        }
        if let Some(cause) = &self.cause {
            parts.push(cause.clone());
        }
        if let Some(first) = self.failures.first() {
            let mut first = first.trim_end().to_owned();
            if !first.ends_with('.') {
                first.push('.');
            }
            parts.push(first);
        }
        match self.failures.len() {
            0 | 1 => {}
            2 => parts.push("1 more problem.".into()),
            n => parts.push(format!("{} more problems.", n - 1)),
        }
        Some(parts.join(" "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn item() -> Item {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut item = Item::prepare(file.path(), "bucket", "private-test", 60).unwrap();
        item.state = State::Signing;
        item.generation = Some(Uuid::new_v4());
        item.pending_generation = Some(Uuid::new_v4());
        item
    }

    fn link() -> Link {
        Link {
            url: "https://example.invalid/?Authorization=private".into(),
            issued_at: chrono::Utc::now().timestamp(),
            expires_at: chrono::Utc::now().timestamp() + 3600,
        }
    }

    #[test]
    fn recovering_a_legacy_link_preserves_its_token_and_expiry() {
        let now = chrono::Utc::now().timestamp();
        for pending in [false, true] {
            let mut item = item();
            item.name = "C++ & notes\\2026.pdf".into();
            item.destination = format!("tempshare/{}/{}", item.id, item.name);
            let generation = Uuid::new_v4();
            if pending {
                item.pending_generation = Some(generation);
            } else {
                item.pending_generation = None;
                item.generation = Some(generation);
                item.state = State::Ready;
            }
            let base = format!(
                "https://example.invalid/file/{}/tempshare/{}",
                item.bucket_name, item.id
            );
            let saved = Link {
                url: format!("{base}/C++%20&%20notes\\2026.pdf?Authorization=fixture%2Btoken"),
                issued_at: now,
                expires_at: now + 300,
            };
            let RecoverOutcome::Live(link) = recover_saved_link(&mut item, |id| {
                assert_eq!(id, generation);
                Lookup::Found(saved.clone())
            }) else {
                panic!("expected a live link");
            };
            assert_eq!(
                link.url,
                format!("{base}/C%2B%2B%20%26%20notes%5C2026.pdf?Authorization=fixture%2Btoken")
            );
            assert_eq!(link.issued_at, saved.issued_at);
            assert_eq!(link.expires_at, saved.expires_at);
            assert_eq!(item.expires_at, Some(saved.expires_at));
            let mut unrelated_url = saved.url.clone();
            item.bucket_name = "another-bucket".into();
            correct_saved_download_path(&item, &mut unrelated_url);
            assert_eq!(unrelated_url, saved.url);
        }
    }

    #[test]
    fn new_link_encodes_the_existing_object_path_without_uploading_again() {
        let (b2, server) = crate::b2::tests::fixture(vec![
            ("b2_list_file_versions", serde_json::json!("__echo_version")),
            (
                "b2_get_download_authorization",
                serde_json::json!({"authorizationToken": "new+token", "__any_prefix": true}),
            ),
        ]);
        let (mut worker, events, _dir) = worker_with(Some(b2));
        let mut item = item();
        item.name = "C++ & notes\\2026.pdf".into();
        item.destination = format!("tempshare/{}/{}", item.id, item.name);
        item.sha1 = "aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d".into();
        item.size = 5;
        item.version_id = Some("exact-version-id".into());
        item.state = State::Ready;
        item.pending_generation = None;
        worker.commit(item.clone()).unwrap();

        worker.execute(Command::NewLink(item.id, 5)).unwrap();
        server.join().unwrap();
        let link = events
            .try_iter()
            .find_map(|e| match e {
                Event::Link(id, link, _) if id == item.id => Some(link),
                _ => None,
            })
            .expect("new link");
        let expected = format!(
            "/tempshare/{}/C%2B%2B%20%26%20notes%5C2026.pdf?Authorization=new%2Btoken",
            item.id
        );
        assert!(link.url.ends_with(&expected));
        assert_eq!(link.expires_at - link.issued_at, 300);
        assert_eq!(worker.find(item.id).unwrap().version_id, item.version_id);
    }

    #[test]
    fn recovers_secret_written_before_journal_commit() {
        let mut item = item();
        let pending = item.pending_generation.unwrap();
        let restored = recover_item(&mut item, |id| {
            if id == pending {
                Lookup::Found(link())
            } else {
                Lookup::Missing
            }
        });
        assert!(restored.is_some());
        assert_eq!(item.state, State::Ready);
        assert_eq!(item.generation, Some(pending));
        assert!(item.pending_generation.is_none());
        let serialized = serde_json::to_string(&item).unwrap();
        assert!(!serialized.contains("Authorization"));
    }

    #[test]
    fn unavailable_keychain_preserves_pending_generation_and_recovers_in_app_and_on_restart() {
        let mut item = item();
        let pending = item.pending_generation.unwrap();
        // First startup: keychain locked/unavailable. Must demote from Signing to Uploaded so
        // deletion is not blocked, while keeping pending_generation intact.
        assert!(recover_item(&mut item, |_| Lookup::Unavailable).is_none());
        assert_eq!(item.state, State::Uploaded);
        assert!(item.has_recoverable_key());
        assert_eq!(item.pending_generation, Some(pending));
        assert!(item.error.is_some());

        // In-app retry while still unavailable must NOT overwrite or drop pending_generation.
        let (mut worker, events, _dir) = worker_with(None);
        let id = item.id;
        worker.commit(item.clone()).unwrap();
        let mut stored = worker.find(id).unwrap();
        let err = worker
            .recover_link_in_app(&mut stored, |_| Lookup::Unavailable)
            .unwrap_err();
        assert!(err.contains("still unavailable"));
        let stored = worker.find(id).unwrap();
        assert_eq!(stored.pending_generation, Some(pending));
        assert_eq!(stored.state, State::Uploaded);

        // Unlocking keychain and retrying in-app recovers the link and clears the stale error.
        let mut stored = worker.find(id).unwrap();
        worker
            .recover_link_in_app(&mut stored, |gen_id| {
                if gen_id == pending {
                    Lookup::Found(link())
                } else {
                    Lookup::Missing
                }
            })
            .unwrap();
        let stored = worker.find(id).unwrap();
        assert_eq!(stored.state, State::Ready);
        assert_eq!(stored.generation, Some(pending));
        assert!(stored.pending_generation.is_none());
        assert!(stored.error.is_none(), "recovery must clear stale warning");
        assert!(
            events
                .try_iter()
                .any(|e| matches!(e, Event::Link(lid, _, true) if lid == id))
        );

        // Same round-trip for a State::Ready item whose generation is locked on startup.
        let mut ready = super::tests::item();
        ready.state = State::Ready;
        ready.pending_generation = None;
        let gen_id = ready.generation.unwrap();
        assert!(recover_item(&mut ready, |_| Lookup::Unavailable).is_none());
        assert_eq!(
            ready.state,
            State::Uploaded,
            "locked Ready row must not show as expired"
        );
        assert!(ready.has_recoverable_key());
        assert_eq!(ready.generation, Some(gen_id));
        let restored = recover_item(&mut ready, |g| {
            if g == gen_id {
                Lookup::Found(link())
            } else {
                Lookup::Missing
            }
        });
        assert!(restored.is_some());
        assert_eq!(ready.state, State::Ready);
        assert!(ready.error.is_none());
    }

    #[test]
    fn failed_replacement_retains_previous_secret_and_expiry() {
        let mut item = item();
        let previous = item.generation.unwrap();
        let old = link();
        let restored = recover_item(&mut item, |id| {
            if id == previous {
                Lookup::Found(old.clone())
            } else {
                Lookup::Missing
            }
        })
        .unwrap();
        assert_eq!(restored.url, old.url);
        assert_eq!(item.expires_at, Some(old.expires_at));
        assert_eq!(item.generation, Some(previous));
        assert_eq!(item.state, State::Ready);
    }

    #[test]
    fn missing_session_secret_never_silently_renews() {
        let mut item = item();
        assert!(recover_item(&mut item, |_| Lookup::Missing).is_none());
        assert_eq!(item.state, State::Uploaded);
        assert!(item.pending_generation.is_none());
    }

    #[test]
    fn interrupted_delete_never_offers_resharing() {
        for initial in [State::Deleting, State::DeleteFailed] {
            for mode in ["missing", "unavailable", "found"] {
                let mut item = item();
                item.state = initial.clone();
                item.error = Some("Delete failed earlier.".into());
                let gen_id = item.generation;
                let pend_id = item.pending_generation;
                let restored = recover_item(&mut item, |_| match mode {
                    "unavailable" => Lookup::Unavailable,
                    "found" => Lookup::Found(link()),
                    _ => Lookup::Missing,
                });
                assert!(
                    restored.is_none(),
                    "{initial:?}/{mode} must not restore link"
                );
                assert_eq!(
                    item.state,
                    State::DeleteFailed,
                    "{initial:?}/{mode} must stay DeleteFailed"
                );
                assert!(
                    item.error.is_some(),
                    "{initial:?}/{mode} must preserve delete warning"
                );
                assert_eq!(
                    item.generation, gen_id,
                    "{initial:?}/{mode} must retain generation for post-delete cleanup"
                );
                assert_eq!(
                    item.pending_generation, pend_id,
                    "{initial:?}/{mode} must retain pending_generation for post-delete cleanup"
                );
            }
        }
    }

    #[test]
    fn records_left_queued_become_retryable() {
        let mut item = item();
        item.state = State::Queued;
        item.generation = None;
        recover_item(&mut item, |_| Lookup::Missing);
        assert_eq!(item.state, State::NeedsAttention);
        assert!(item.error.is_some());
    }

    #[test]
    fn delete_while_offline_does_not_commit_deleting_state() {
        let (mut worker, _events, _dir) = worker_with(None);
        let mut item = item();
        item.state = State::Ready;
        item.version_id = Some("v1".into());
        let id = item.id;
        worker.commit(item).unwrap();
        let err = worker.execute(Command::Delete(id)).unwrap_err();
        assert!(err.contains("Connect"));
        assert_eq!(
            worker.find(id).unwrap().state,
            State::Ready,
            "offline delete must not leave the item stuck in Deleting"
        );
    }

    #[test]
    fn delete_from_wrong_bucket_preserves_ready_item_and_live_link() {
        let b2 = crate::b2::tests::fixture_origin("http://127.0.0.1:1".into());
        let (mut worker, _events, _dir) = worker_with(Some(b2));
        let mut item = item();
        item.bucket_id = "other-bucket-id".into();
        item.bucket_name = "bucket-a".into();
        item.state = State::Ready;
        item.version_id = Some("v1".into());
        let id = item.id;
        let saved = link();
        worker.links.insert(id, saved.clone());
        worker.commit(item).unwrap();

        let err = worker.execute(Command::Delete(id)).unwrap_err();
        assert!(err.contains("bucket-a"), "must name required bucket: {err}");
        let stored = worker.find(id).unwrap();
        assert_eq!(stored.state, State::Ready, "row must stay Ready");
        assert!(worker.links.contains_key(&id), "live link must stay intact");
    }

    #[test]
    fn batch_summary_names_problems_without_hiding_successes() {
        let ok = Batch {
            total: 3,
            shared: 3,
            ..Batch::default()
        };
        assert_eq!(ok.summary(), None);
        let single = Batch {
            total: 1,
            failures: vec!["a.iso: too big".into()],
            ..Batch::default()
        };
        assert_eq!(single.summary().unwrap(), "a.iso: too big.");
        let stopped = Batch {
            total: 10,
            shared: 2,
            stopped: true,
            not_started: 7,
            failures: vec!["clip.mp4: Operation stopped.".into(), "b: y".into()],
            ..Batch::default()
        };
        assert_eq!(
            stopped.summary().unwrap(),
            "2 of 10 shared. Stopped; 7 not started. clip.mp4: Operation stopped. 1 more problem."
        );
    }

    fn worker_with(b2: Option<B2>) -> (Worker, Receiver<Event>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let (store, journal) = Store::open(dir.path().join("history")).unwrap();
        let (sender, events) = mpsc::sync_channel(128);
        let worker = Worker {
            store,
            journal,
            sender,
            wake: Box::new(|| {}),
            cancel: Arc::default(),
            progress: Arc::default(),
            pending: Arc::default(),
            upload_started: false,
            remote_empty: false,
            b2,
            session: None,
            links: HashMap::new(),
            storage_failed: false,
        };
        (worker, events, dir)
    }

    #[test]
    fn rejected_key_mid_batch_goes_offline_and_keeps_unstarted_files() {
        let (b2, server) = crate::b2::tests::fixture(vec![(
            "b2_list_file_versions",
            serde_json::json!({"__status": 401}),
        )]);
        let (mut worker, events, dir) = worker_with(Some(b2));
        let paths: Vec<PathBuf> = ["a.txt", "b.txt", "c.txt"]
            .iter()
            .map(|name| {
                let path = dir.path().join(name);
                std::fs::write(&path, name).unwrap();
                path
            })
            .collect();
        let error = worker
            .execute(Command::Upload {
                paths: paths.clone(),
                resume: vec![],
                minutes: 60,
                epoch: 0,
            })
            .unwrap_err();
        server.join().unwrap();
        assert!(error.starts_with("0 of 3 shared. The key was rejected; 3 files wait"));
        assert!(worker.b2.is_none());
        assert!(
            worker
                .journal
                .items
                .iter()
                .all(|i| i.state == State::Deleted)
        );
        let events: Vec<Event> = events.try_iter().collect();
        assert!(
            events
                .iter()
                .any(|e| matches!(e, Event::Requeue(rest, false, 0) if *rest == paths))
        );
        assert!(events.iter().any(|e| matches!(e, Event::Connection(None))));
    }

    #[test]
    fn outage_mid_batch_pauses_and_keeps_every_unsent_file() {
        let (b2, server) = crate::b2::tests::fixture(vec![(
            "b2_list_file_versions",
            serde_json::json!({"__status": 503}),
        )]);
        let (mut worker, events, dir) = worker_with(Some(b2));
        let paths: Vec<PathBuf> = ["a.txt", "b.txt", "c.txt"]
            .iter()
            .map(|name| {
                let path = dir.path().join(name);
                std::fs::write(&path, name).unwrap();
                path
            })
            .collect();
        let error = worker
            .execute(Command::Upload {
                paths: paths.clone(),
                resume: vec![],
                minutes: 60,
                epoch: 0,
            })
            .unwrap_err();
        server.join().unwrap();
        assert!(error.contains("3 files wait; use resume waiting to retry."));
        assert!(error.contains("temporarily unavailable"));
        assert!(worker.b2.is_some(), "an outage keeps the session");
        assert!(
            worker
                .journal
                .items
                .iter()
                .all(|i| i.state == State::Deleted)
        );
        assert!(
            events
                .try_iter()
                .any(|e| matches!(e, Event::Requeue(rest, true, 0) if rest == paths))
        );
    }

    #[test]
    fn renewal_rejects_replaced_bucket_before_uploading_queued_paths() {
        let current = crate::b2::tests::fixture_origin("http://127.0.0.1:1".into());
        let (mut worker, events, dir) = worker_with(Some(current));
        let credentials = Credentials {
            key_id: "id".into(),
            key: "key".into(),
        };
        worker.session = Some((credentials.clone(), "private-test".into(), 0));
        let same_identity = crate::b2::tests::fixture_origin("http://127.0.0.1:1".into());
        worker
            .refresh_with(|_, name, _| {
                assert_eq!(name, "private-test");
                Ok(same_identity)
            })
            .unwrap();
        assert!(events.try_recv().is_err());
        assert_eq!(worker.b2.as_ref().unwrap().bucket.bucket_id, "bucket");

        worker.session = Some((credentials, "private-test".into(), 0));
        let mut replacement = crate::b2::tests::fixture_origin("http://127.0.0.1:1".into());
        replacement.bucket.bucket_id = "replacement".into();
        let error = worker.refresh_with(|_, _, _| Ok(replacement)).unwrap_err();
        assert!(error.contains("bucket changed"), "{error}");
        assert!(worker.b2.is_none());
        assert!(matches!(events.try_recv(), Ok(Event::Connection(None))));

        let path = dir.path().join("queued.txt");
        std::fs::write(&path, "queued").unwrap();
        assert!(
            worker
                .execute(Command::Upload {
                    paths: vec![path.clone()],
                    resume: vec![],
                    minutes: 60,
                    epoch: 2,
                })
                .is_err()
        );
        assert!(worker.journal.items.is_empty());
        assert!(
            matches!(events.try_recv(), Ok(Event::Requeue(paths, false, 2)) if paths == vec![path])
        );
    }

    #[test]
    fn stop_during_sign_in_renewal_keeps_the_session_and_discards() {
        let (mut worker, events, _dir) = worker_with(None);
        worker.session = Some((
            Credentials {
                key_id: "k".into(),
                key: "s".into(),
            },
            "bucket".into(),
            0,
        ));
        worker.cancel.cancel();
        let error = worker
            .execute(Command::Upload {
                paths: vec![PathBuf::from("x.txt")],
                resume: vec![],
                minutes: 60,
                epoch: 0,
            })
            .unwrap_err();
        assert_eq!(error, "Stopped; 1 not started.");
        assert!(worker.session.is_some());
        assert!(!events.try_iter().any(|e| matches!(e, Event::Requeue(..))));
    }

    #[test]
    fn usage_cap_mid_batch_pauses_and_leaves_no_stuck_rows() {
        let (b2, server) = crate::b2::tests::fixture(vec![(
            "b2_list_file_versions",
            serde_json::json!({"__status": 403, "code": "transaction_cap_exceeded"}),
        )]);
        let (mut worker, events, dir) = worker_with(Some(b2));
        let paths: Vec<PathBuf> = ["a.txt", "b.txt", "c.txt"]
            .iter()
            .map(|name| {
                let path = dir.path().join(name);
                std::fs::write(&path, name).unwrap();
                path
            })
            .collect();
        let error = worker
            .execute(Command::Upload {
                paths: paths.clone(),
                resume: vec![],
                minutes: 60,
                epoch: 7,
            })
            .unwrap_err();
        server.join().unwrap();
        assert!(error.contains("usage cap reached"));
        assert!(
            worker
                .journal
                .items
                .iter()
                .all(|i| i.state == State::Deleted)
        );
        assert!(
            events
                .try_iter()
                .any(|e| matches!(e, Event::Requeue(rest, true, 7) if rest == paths))
        );
    }

    #[test]
    fn a_network_failure_after_the_upload_began_stays_uncertain() {
        let (b2, server) = crate::b2::tests::fixture(vec![
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            ("b2_get_upload_url", serde_json::json!({"__status": 500})),
        ]);
        let (mut worker, _events, dir) = worker_with(Some(b2));
        let path = dir.path().join("note.txt");
        std::fs::write(&path, "x").unwrap();
        let mut item = Item::prepare(&path, "bucket", "private-test", 60).unwrap();
        item.state = State::Uncertain;
        let id = item.id;
        worker.commit(item).unwrap();
        let _ = worker.execute(Command::Retry(id, 60));
        server.join().unwrap();
        let record = worker.find(id).unwrap();
        assert_eq!(
            record.state,
            State::Uncertain,
            "a failed request may have reached B2"
        );
        assert!(worker.remote_empty);
    }

    #[test]
    fn old_deleted_records_are_pruned() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let template = Item::prepare(file.path(), "b", "private-test", 60).unwrap();
        let mut items: Vec<Item> = (0..KEEP_DELETED + 10)
            .map(|_| {
                let mut i = template.clone();
                i.id = Uuid::new_v4();
                i.state = State::Deleted;
                i
            })
            .collect();
        items.push(template.clone());
        let newest_deleted = items[KEEP_DELETED + 9].id;
        prune_deleted(&mut items);
        assert_eq!(items.len(), KEEP_DELETED + 1);
        assert!(items.iter().any(|i| i.id == newest_deleted));
        assert!(
            items.iter().any(|i| i.id == template.id),
            "live records stay"
        );
    }

    #[test]
    #[cfg(unix)]
    fn unrepresentable_source_path_does_not_stop_the_batch() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
        let (b2, server) = crate::b2::tests::fixture(vec![
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            (
                "b2_get_upload_url",
                serde_json::json!({"uploadUrl": "TEST_ORIGIN/b2api/v4/upload", "authorizationToken": "test-token"}),
            ),
            ("upload", serde_json::json!("__echo_upload")),
            ("b2_list_file_versions", serde_json::json!("__echo_version")),
            (
                "b2_get_download_authorization",
                serde_json::json!({"authorizationToken": "tok", "__any_prefix": true}),
            ),
        ]);
        let (mut worker, events, dir) = worker_with(Some(b2));
        let parent = dir.path().join(OsStr::from_bytes(b"bad-\xff"));
        std::fs::create_dir(&parent).unwrap();
        let rejected = parent.join("report.pdf");
        let accepted = dir.path().join("valid.txt");
        for path in [&rejected, &accepted] {
            std::fs::write(path, "hello").unwrap();
        }
        let error = worker
            .execute(Command::Upload {
                paths: vec![rejected, accepted],
                resume: vec![],
                minutes: 5,
                epoch: 0,
            })
            .unwrap_err();
        assert!(error.contains("report.pdf"), "{error}");
        assert!(
            error.contains("file path must contain valid Unicode"),
            "{error}"
        );
        assert!(!worker.storage_failed);
        assert!(!events.try_iter().any(|e| matches!(e, Event::Fatal(_))));
        server.join().unwrap();
        drop(worker);
        let (_, journal) = Store::open(dir.path().join("history")).unwrap();
        assert_eq!(journal.items.len(), 1);
        assert_eq!(journal.items[0].name, "valid.txt");
        assert_eq!(journal.items[0].state, State::Ready);
    }

    #[test]
    fn batch_uploads_all_files_before_signing_and_resumes_unsigned_batch() {
        // Two files are both uploaded in Phase 1 before either is signed in Phase 2.
        // If signing hits a usage cap, both uploaded versions get an error, pause the queue,
        // emit PendingSign, and can be signed together with Command::SignBatch.
        let (b2, server) = crate::b2::tests::fixture(vec![
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            (
                "b2_get_upload_url",
                serde_json::json!({"uploadUrl": "TEST_ORIGIN/b2api/v4/upload", "authorizationToken": "test-token"}),
            ),
            ("upload", serde_json::json!("__echo_upload")),
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            (
                "b2_get_upload_url",
                serde_json::json!({"uploadUrl": "TEST_ORIGIN/b2api/v4/upload", "authorizationToken": "test-token"}),
            ),
            ("upload", serde_json::json!("__echo_upload")),
            (
                "b2_list_file_versions",
                serde_json::json!({"__status": 403, "code": "transaction_cap_exceeded"}),
            ),
        ]);
        let (mut worker, events, dir) = worker_with(Some(b2));
        let paths: Vec<PathBuf> = ["a.txt", "b.txt"]
            .iter()
            .map(|name| {
                let path = dir.path().join(name);
                std::fs::write(&path, "hello").unwrap();
                path
            })
            .collect();
        let error = worker
            .execute(Command::Upload {
                paths,
                resume: vec![],
                minutes: 5,
                epoch: 3,
            })
            .unwrap_err();
        server.join().unwrap();
        assert_eq!(worker.journal.items.len(), 2);
        let expected_ids: Vec<Uuid> = worker.journal.items.iter().map(|i| i.id).collect();
        for stored in &worker.journal.items {
            assert_eq!(stored.version_id.as_deref(), Some("exact-version-id"));
            assert_eq!(stored.state, State::Uploaded, "stays visible and retryable");
            assert!(
                stored.pending_sign,
                "pending_sign intent must persist in journal (S1-2)"
            );
            assert!(
                stored.error.is_some(),
                "unvisited uploaded rows must carry the signing failure reason"
            );
        }
        assert!(error.contains("2 uploaded without a link"), "{error}");
        assert!(error.contains("a.txt: B2 usage cap reached"), "{error}");
        let evs: Vec<Event> = events.try_iter().collect();
        assert!(
            evs.iter().any(|e| matches!(
                e,
                Event::BatchInterrupted {
                    pause: true,
                    epoch: 3,
                    ids,
                } if ids.len() == 2
            )),
            "systemic signing failure must emit BatchInterrupted(pause=true, epoch)"
        );

        // Simulate full restart: drop worker to release lock, reopen Store from disk, and
        // confirm pending_sign survived restart (S1-2).
        drop(worker);
        let (reopened_store, reopened_journal) = Store::open(dir.path().join("history")).unwrap();
        assert!(
            reopened_journal.items.iter().all(|i| i.pending_sign),
            "pending_sign must survive restart"
        );
        let (sender2, _events2) = mpsc::sync_channel(128);
        let mut worker = Worker {
            store: reopened_store,
            journal: reopened_journal,
            sender: sender2,
            wake: Box::new(|| {}),
            cancel: Arc::default(),
            progress: Arc::default(),
            pending: Arc::default(),
            upload_started: false,
            remote_empty: false,
            b2: None,
            session: None,
            links: HashMap::new(),
            storage_failed: false,
        };

        // Connecting to a different bucket must NOT consume or clear pending_sign (S1-2).
        let mut wrong_b2 = crate::b2::tests::fixture_origin("http://127.0.0.1:1".into());
        wrong_b2.bucket.bucket_id = "other-id".into();
        wrong_b2.bucket.bucket_name = "other-bucket".into();
        worker.b2 = Some(wrong_b2);
        let wrong_err = worker
            .execute(Command::SignBatch {
                ids: expected_ids.clone(),
                minutes: 5,
                epoch: 3,
            })
            .unwrap_err();
        assert!(wrong_err.contains("private-test"), "{wrong_err}");
        assert!(
            worker.journal.items.iter().all(|i| i.pending_sign),
            "wrong bucket must leave pending_sign intact"
        );

        // Now resume signing both uploaded items in one Command::SignBatch on the original bucket.
        let (b2_resume, server_resume) = crate::b2::tests::fixture(vec![
            ("b2_list_file_versions", serde_json::json!("__echo_version")),
            (
                "b2_get_download_authorization",
                serde_json::json!({"authorizationToken": "tok-a", "__any_prefix": true}),
            ),
            ("b2_list_file_versions", serde_json::json!("__echo_version")),
            (
                "b2_get_download_authorization",
                serde_json::json!({"authorizationToken": "tok-b", "__any_prefix": true}),
            ),
        ]);
        worker.b2 = Some(b2_resume);
        worker
            .execute(Command::SignBatch {
                ids: expected_ids,
                minutes: 5,
                epoch: 3,
            })
            .unwrap();
        server_resume.join().unwrap();
        for stored in &worker.journal.items {
            assert_eq!(stored.state, State::Ready);
            assert!(!stored.pending_sign);
            assert!(stored.error.is_none());
        }
    }

    #[test]
    fn phase1_systemic_outage_skips_phase2_b2_calls_and_pauses() {
        // File 1 uploads cleanly, file 2 hits a 503 outage in Phase 1.
        // Phase 2 must make zero additional B2 calls into the outage.
        let (b2, server) = crate::b2::tests::fixture(vec![
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            (
                "b2_get_upload_url",
                serde_json::json!({"uploadUrl": "TEST_ORIGIN/b2api/v4/upload", "authorizationToken": "test-token"}),
            ),
            ("upload", serde_json::json!("__echo_upload")),
            (
                "b2_list_file_versions",
                serde_json::json!({"__status": 503}),
            ),
        ]);
        let (mut worker, events, dir) = worker_with(Some(b2));
        let paths: Vec<PathBuf> = ["a.txt", "b.txt", "c.txt"]
            .iter()
            .map(|name| {
                let path = dir.path().join(name);
                std::fs::write(&path, "hello").unwrap();
                path
            })
            .collect();
        let error = worker
            .execute(Command::Upload {
                paths: paths.clone(),
                resume: vec![],
                minutes: 5,
                epoch: 9,
            })
            .unwrap_err();
        server.join().unwrap();
        let uploaded: Vec<&Item> = worker
            .journal
            .items
            .iter()
            .filter(|i| i.state == State::Uploaded)
            .collect();
        assert_eq!(uploaded.len(), 1);
        assert!(uploaded[0].pending_sign);
        assert!(uploaded[0].error.is_some());
        let id = uploaded[0].id;
        assert!(error.contains("1 uploaded without a link"), "{error}");
        let evs: Vec<Event> = events.try_iter().collect();
        assert!(evs.iter().any(|e| matches!(
            e,
            Event::BatchInterrupted {
                pause: true,
                epoch: 9,
                ids,
            } if *ids == vec![id]
        )));
        assert!(
            evs.iter()
                .any(|e| matches!(e, Event::Requeue(rest, true, 9) if *rest == paths[1..]))
        );

        // Resuming with ONE combined Command::Upload signs file 1 and uploads+signs files 2 & 3 together (O2-1).
        let (b2_resume, server_resume) = crate::b2::tests::fixture(vec![
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            (
                "b2_get_upload_url",
                serde_json::json!({"uploadUrl": "TEST_ORIGIN/b2api/v4/upload", "authorizationToken": "test-token"}),
            ),
            ("upload", serde_json::json!("__echo_upload")),
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            (
                "b2_get_upload_url",
                serde_json::json!({"uploadUrl": "TEST_ORIGIN/b2api/v4/upload", "authorizationToken": "test-token"}),
            ),
            ("upload", serde_json::json!("__echo_upload")),
            ("b2_list_file_versions", serde_json::json!("__echo_version")),
            (
                "b2_get_download_authorization",
                serde_json::json!({"authorizationToken": "tok-a", "__any_prefix": true}),
            ),
            ("b2_list_file_versions", serde_json::json!("__echo_version")),
            (
                "b2_get_download_authorization",
                serde_json::json!({"authorizationToken": "tok-b", "__any_prefix": true}),
            ),
            ("b2_list_file_versions", serde_json::json!("__echo_version")),
            (
                "b2_get_download_authorization",
                serde_json::json!({"authorizationToken": "tok-c", "__any_prefix": true}),
            ),
        ]);
        worker.b2 = Some(b2_resume);
        worker
            .execute(Command::Upload {
                paths: paths[1..].to_vec(),
                resume: vec![id],
                minutes: 5,
                epoch: 9,
            })
            .unwrap();
        server_resume.join().unwrap();
        let ready_count = worker
            .journal
            .items
            .iter()
            .filter(|i| i.state == State::Ready && !i.pending_sign)
            .count();
        assert_eq!(
            ready_count, 3,
            "all three files signed together in one batch"
        );
    }

    #[test]
    fn abrupt_exit_after_transfer_preserves_pending_sign_and_non_systemic_error_clears_it() {
        // S1-2: transfer() sets pending_sign=true immediately at durable State::Uploaded commit,
        // so an abrupt exit before sign_batch still preserves batch resume on restart.
        let (b2, server) = crate::b2::tests::fixture(vec![
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            (
                "b2_get_upload_url",
                serde_json::json!({"uploadUrl": "TEST_ORIGIN/b2api/v4/upload", "authorizationToken": "test-token"}),
            ),
            ("upload", serde_json::json!("__echo_upload")),
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            (
                "b2_get_upload_url",
                serde_json::json!({"uploadUrl": "TEST_ORIGIN/b2api/v4/upload", "authorizationToken": "test-token"}),
            ),
            ("upload", serde_json::json!("__echo_upload")),
        ]);
        let (mut worker, _events, dir) = worker_with(Some(b2));
        let mut ids = Vec::new();
        for name in ["first.txt", "second.txt"] {
            let path = dir.path().join(name);
            std::fs::write(&path, "hello").unwrap();
            let item = Item::prepare(&path, "bucket", "private-test", 5).unwrap();
            ids.push(item.id);
            worker.commit(item.clone()).unwrap();
            worker.upload_only(item, true).unwrap();
        }
        server.join().unwrap();
        // Simulate abrupt crash without running sign_batch.
        drop(worker);

        let (store2, journal2) = Store::open(dir.path().join("history")).unwrap();
        assert_eq!(journal2.items.len(), 2);
        assert!(
            journal2
                .items
                .iter()
                .all(|i| i.state == State::Uploaded && i.pending_sign),
            "uploaded items must persist pending_sign even if process exits before handback"
        );

        // N3-1: a non-systemic signing error on the original bucket (e.g. externally removed
        // version) clears pending_sign so it does not lock the drop zone, while file 2 signs.
        let (b2_sign, server_sign) = crate::b2::tests::fixture(vec![
            (
                "b2_list_file_versions",
                serde_json::json!({"files": [], "nextFileName": null}),
            ),
            ("b2_list_file_versions", serde_json::json!("__echo_version")),
            (
                "b2_get_download_authorization",
                serde_json::json!({"authorizationToken": "tok-2", "__any_prefix": true}),
            ),
        ]);
        let (tx, _rx) = mpsc::sync_channel(128);
        let mut worker2 = Worker {
            store: store2,
            journal: journal2,
            sender: tx,
            wake: Box::new(|| {}),
            cancel: Arc::default(),
            progress: Arc::default(),
            pending: Arc::default(),
            upload_started: false,
            remote_empty: false,
            b2: Some(b2_sign),
            session: None,
            links: HashMap::new(),
            storage_failed: false,
        };
        let err = worker2
            .execute(Command::SignBatch {
                ids: ids.clone(),
                minutes: 5,
                epoch: 0,
            })
            .unwrap_err();
        server_sign.join().unwrap();
        assert!(err.contains("1 of 2 shared"), "{err}");
        let first = worker2.find(ids[0]).unwrap();
        assert_eq!(first.state, State::Uploaded);
        assert!(
            !first.pending_sign,
            "non-systemic signing failure must clear pending_sign (N3-1)"
        );
        assert!(first.error.is_some());
        let second = worker2.find(ids[1]).unwrap();
        assert_eq!(second.state, State::Ready);
        assert!(!second.pending_sign);
    }

    #[test]
    fn clearing_pending_links_after_cancel_is_saved_to_disk() {
        let (mut worker, _events, dir) = worker_with(None);
        let mut item = item();
        item.state = State::Uploaded;
        item.pending_sign = true;
        let id = item.id;
        worker.commit(item).unwrap();
        worker.cancel.cancel();
        worker
            .execute(Command::DismissPendingSign(vec![id]))
            .unwrap();
        drop(worker);
        let (_, journal) = Store::open(dir.path().join("history")).unwrap();
        let restored = journal.items.iter().find(|item| item.id == id).unwrap();
        assert!(!restored.pending_sign);
        assert_eq!(restored.state, State::Uploaded);
    }

    #[test]
    fn commands_without_a_connection_hand_back_only_their_own_files_and_links() {
        let (mut worker, events, _dir) = worker_with(None);
        let paths = vec![PathBuf::from("x.txt")];
        let upload_resume = Uuid::new_v4();
        assert!(
            worker
                .execute(Command::Upload {
                    paths: paths.clone(),
                    resume: vec![upload_resume],
                    minutes: 60,
                    epoch: 0,
                })
                .is_err()
        );
        assert!(matches!(events.try_recv(), Ok(Event::Requeue(rest, false, 0)) if rest == paths));
        assert!(
            matches!(events.try_recv(), Ok(Event::BatchInterrupted { pause: false, epoch: 0, ids }) if ids == vec![upload_resume])
        );

        let sign_resume = Uuid::new_v4();
        assert!(
            worker
                .execute(Command::SignBatch {
                    ids: vec![sign_resume],
                    minutes: 60,
                    epoch: 1
                })
                .is_err()
        );
        assert!(
            matches!(events.try_recv(), Ok(Event::BatchInterrupted { pause: false, epoch: 1, ids }) if ids == vec![sign_resume])
        );
        assert!(events.try_recv().is_err());
    }

    #[test]
    fn changed_source_that_never_reached_b2_becomes_removable() {
        let (b2, server) = crate::b2::tests::fixture(vec![(
            "b2_list_file_versions",
            serde_json::json!({"files": [], "nextFileName": null}),
        )]);
        let (mut worker, _events, dir) = worker_with(Some(b2));
        let path = dir.path().join("draft.txt");
        std::fs::write(&path, "first").unwrap();
        let mut item = Item::prepare(&path, "bucket", "private-test", 60).unwrap();
        item.state = State::NeedsAttention;
        let id = item.id;
        worker.commit(item).unwrap();
        std::fs::write(&path, "edited").unwrap();
        let error = worker.execute(Command::Retry(id, 60)).unwrap_err();
        server.join().unwrap();
        assert!(error.contains("changed or moved"));
        assert_eq!(worker.find(id).unwrap().state, State::NeedsAttention);
        worker.execute(Command::Forget(id)).unwrap();
        assert_eq!(worker.find(id).unwrap().state, State::Deleted);
    }

    #[test]
    fn interrupted_upload_is_not_assumed_complete() {
        let mut item = item();
        item.state = State::Uploading;
        recover_item(&mut item, |_| Lookup::Missing);
        assert_eq!(item.state, State::Uncertain);
    }

    #[test]
    fn cancellation_interrupts_an_in_flight_request_promptly() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected_tx, connected_rx) = mpsc::channel();
        let hold = std::thread::spawn(move || {
            if let Ok((stream, _)) = listener.accept() {
                let _ = connected_tx.send(());
                // Hold the socket open without replying so the client blocks reading headers.
                std::thread::sleep(Duration::from_secs(5));
                drop(stream);
            }
        });
        let b2 = crate::b2::tests::fixture_origin(format!("http://{addr}"));
        let (mut worker, _events, _dir) = worker_with(Some(b2));
        let item = item();
        let id = item.id;
        worker.commit(item).unwrap();
        let cancel = worker.cancel.clone();
        let started = Instant::now();
        let killer = std::thread::spawn(move || {
            let _ = connected_rx.recv_timeout(Duration::from_secs(2));
            std::thread::sleep(Duration::from_millis(50));
            cancel.cancel();
        });
        let err = worker.execute(Command::Retry(id, 60)).unwrap_err();
        killer.join().unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "cancellation should abort the stalling B2 request promptly"
        );
        assert!(err.contains("Operation stopped"), "{err}");
        drop(hold);
    }
}
