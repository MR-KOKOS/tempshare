use crate::{
    history::{Journal, Store},
    model::{Item, MAX_FILE_SIZE, MAX_QUEUE, State},
    render::{Canvas, Color, FontAtlas, Pos, Rect},
    secrets::{Credentials, Link},
    worker::{self, Command, Event, Handle},
};
use chrono::{Local, TimeZone};
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::Ordering, mpsc},
    time::{Duration, Instant},
};
use uuid::Uuid;
use winit::{
    application::ApplicationHandler,
    dpi::LogicalSize,
    event::{ElementState, Modifiers, MouseButton, MouseScrollDelta, StartCause, WindowEvent},
    event_loop::{ActiveEventLoop, ControlFlow, EventLoop, EventLoopProxy},
    keyboard::{Key, NamedKey},
    window::{CursorIcon, Theme, Window, WindowAttributes, WindowId, WindowLevel},
};

/// Link-length units. Ranges stop short of the next unit so every length has one spelling,
/// and days stop at B2's seven-day signing limit.
struct Unit {
    suffix: &'static str,
    minutes: u32,
    min: u32,
    max: u32,
    step: u32,
}
const UNITS: [Unit; 3] = [
    Unit {
        suffix: "m",
        minutes: 1,
        min: 5,
        max: 55,
        step: 5,
    },
    Unit {
        suffix: "h",
        minutes: 60,
        min: 1,
        max: 23,
        step: 1,
    },
    Unit {
        suffix: "d",
        minutes: 1440,
        min: 1,
        max: 7,
        step: 1,
    },
];
const ROW_HEIGHT: f32 = 34.0;
const FLASH: Duration = Duration::from_millis(1600);
const ARM: Duration = Duration::from_secs(3);
/// Minimum delay before a second click/press can confirm deletion (prevents double-click delete, O2-2).
const ARM_MIN: Duration = Duration::from_millis(400);
const TOOLTIP_DELAY: Duration = Duration::from_millis(320);
const PROGRESS_POLL: Duration = Duration::from_millis(250);
const FONT: f32 = 12.5;
const TITLE_FONT: f32 = 13.5;
const SMALL: f32 = 11.0;
/// Above this many live records, the footer suggests deleting old files.
const LARGE_HISTORY: usize = 8000;
const BUSY_MESSAGE: &str = "Busy: wait for the current operation or press stop.";
const CLOCK_MESSAGE: &str = "The system clock moved backwards. Restart TempShare to copy links.";
const CLIPBOARD_FAILED: &str = "Could not copy to the clipboard. Click the file to try again.";

/// Catppuccin roles. Peach is the one loud colour: the link "fuse" and the active choice.
#[derive(Clone, Copy)]
struct Palette {
    base: Color,
    mantle: Color,
    surface: Color,
    overlay: Color,
    subtext: Color,
    text: Color,
    peach: Color,
    green: Color,
    red: Color,
    blue: Color,
    mauve: Color,
    /// Text drawn on a peach fill (selected chips).
    on_accent: Color,
    /// Success text ("copied", the bucket name), kept readable on both bases.
    ok_text: Color,
    /// Standing warnings in small text, kept readable on both bases.
    warn_text: Color,
}

/// Catppuccin Mocha.
const DARK: Palette = Palette {
    base: Color::rgb(0x1E, 0x1E, 0x2E),
    mantle: Color::rgb(0x18, 0x18, 0x25),
    surface: Color::rgb(0x31, 0x32, 0x44),
    overlay: Color::rgb(0x6C, 0x70, 0x86),
    subtext: Color::rgb(0xA6, 0xAD, 0xC8),
    text: Color::rgb(0xCD, 0xD6, 0xF4),
    peach: Color::rgb(0xFA, 0xB3, 0x87),
    green: Color::rgb(0xA6, 0xE3, 0xA1),
    red: Color::rgb(0xF3, 0x8B, 0xA8),
    blue: Color::rgb(0x89, 0xB4, 0xFA),
    mauve: Color::rgb(0xCB, 0xA6, 0xF7),
    on_accent: Color::rgb(0x1E, 0x1E, 0x2E),
    ok_text: Color::rgb(0xA6, 0xE3, 0xA1),
    warn_text: Color::rgb(0xFA, 0xB3, 0x87),
};

/// Catppuccin Latte.
const LIGHT: Palette = Palette {
    base: Color::rgb(0xEF, 0xF1, 0xF5),
    mantle: Color::rgb(0xE6, 0xE9, 0xEF),
    surface: Color::rgb(0xCC, 0xD0, 0xDA),
    overlay: Color::rgb(0x8C, 0x8F, 0xA1),
    subtext: Color::rgb(0x5C, 0x5F, 0x77),
    text: Color::rgb(0x4C, 0x4F, 0x69),
    peach: Color::rgb(0xFE, 0x64, 0x0B),
    green: Color::rgb(0x40, 0xA0, 0x2B),
    red: Color::rgb(0xD2, 0x0F, 0x39),
    blue: Color::rgb(0x1E, 0x66, 0xF5),
    mauve: Color::rgb(0x88, 0x39, 0xEF),
    on_accent: Color::rgb(0x11, 0x11, 0x1B),
    ok_text: Color::rgb(0x4C, 0x4F, 0x69),
    // Latte peach darkened to 4.7:1 on base/mantle; peach itself is 2.4:1 there.
    warn_text: Color::rgb(0xA6, 0x4D, 0x00),
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tone {
    Info,
    Alert,
}

struct FooterParts {
    note: Option<String>,
    copied: String,
    line: String,
    tone: Tone,
}

type Bucket = (String, String);

/// The result of checking dropped or chosen paths off the UI thread.
struct Intake {
    accepted: Vec<PathBuf>,
    skipped: Vec<String>,
    bucket: Option<Bucket>,
}

struct PendingIntake {
    paths: Arc<[PathBuf]>,
    bucket: Option<Bucket>,
    reassigned: HashSet<PathBuf>,
}

/// Stop invalidates the checks still registered here and advances the worker's handback epoch.
#[derive(Default)]
struct Epoch {
    generation: u64,
    checking: usize,
    last_submission: u64,
    pending: HashMap<u64, PendingIntake>,
    picker_open: bool,
}

/// Accepted files the worker has not recorded yet, and the stop epoch every source of files
/// obeys: drop checks, the file dialog and the worker's handbacks. `cancel` (from `stop`)
/// advances the epoch, so anything accepted before it can never start uploading afterwards.
struct Inbox {
    tx: mpsc::Sender<(u64, Intake)>,
    rx: mpsc::Receiver<(u64, Intake)>,
    epoch: Arc<Mutex<Epoch>>,
}

impl Inbox {
    fn new() -> Self {
        let (tx, rx) = mpsc::channel();
        Self {
            tx,
            rx,
            epoch: Arc::default(),
        }
    }
    fn lock(epoch: &Mutex<Epoch>) -> std::sync::MutexGuard<'_, Epoch> {
        epoch
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    fn generation(&self) -> u64 {
        Self::lock(&self.epoch).generation
    }
    fn checking(&self) -> usize {
        Self::lock(&self.epoch).checking
    }
    fn claim(state: &mut Epoch, paths: Arc<[PathBuf]>, bucket: Option<Bucket>) -> u64 {
        state.checking += paths.len();
        state.last_submission += 1;
        let submission = state.last_submission;
        state.pending.insert(
            submission,
            PendingIntake {
                paths,
                bucket,
                reassigned: HashSet::new(),
            },
        );
        submission
    }

    fn last_submission(&self) -> u64 {
        Self::lock(&self.epoch).last_submission
    }

    /// Reassignment satisfies an earlier unbound drop or one already bound to this destination.
    fn consume_reassigned(&self, through: u64, target: &Bucket, paths: &HashSet<PathBuf>) {
        let mut state = Self::lock(&self.epoch);
        for (&submission, pending) in &mut state.pending {
            if submission <= through
                && pending
                    .bucket
                    .as_ref()
                    .is_none_or(|bucket| bucket == target)
            {
                pending.reassigned.extend(
                    pending
                        .paths
                        .iter()
                        .filter(|path| paths.contains(*path))
                        .cloned(),
                );
            }
        }
    }
    /// Checks dropped paths on a background thread with `check`.
    fn submit(
        &mut self,
        paths: Vec<PathBuf>,
        bucket: Option<Bucket>,
        check: impl Fn(&Path) -> Result<(), &'static str> + Send + 'static,
        done: impl FnOnce() + Send + 'static,
    ) {
        if paths.is_empty() {
            return;
        }
        let paths: Arc<[PathBuf]> = paths.into();
        let submission = Self::claim(&mut Self::lock(&self.epoch), paths.clone(), bucket);
        let tx = self.tx.clone();
        std::thread::spawn(move || {
            let _ = tx.send((submission, classify(&paths, &check)));
            done();
        });
    }
    /// Runs the file dialog on a background thread. The chosen paths are counted the moment
    /// the dialog returns (before they are checked), under the epoch current at that moment.
    fn pick(&mut self, bucket: Option<Bucket>, wake: impl Fn() + Send + 'static) {
        self.pick_with(
            bucket,
            || {
                rfd::FileDialog::new()
                    .set_title("Choose files to share")
                    .pick_files()
                    .unwrap_or_default()
            },
            check_path,
            wake,
        );
    }
    fn pick_with(
        &mut self,
        bucket: Option<Bucket>,
        choose: impl FnOnce() -> Vec<PathBuf> + Send + 'static,
        check: impl Fn(&Path) -> Result<(), &'static str> + Send + 'static,
        wake: impl Fn() + Send + 'static,
    ) {
        {
            let mut state = Self::lock(&self.epoch);
            if state.picker_open {
                return;
            }
            state.picker_open = true;
        }
        let (tx, epoch) = (self.tx.clone(), self.epoch.clone());
        std::thread::spawn(move || {
            let paths: Arc<[PathBuf]> = choose().into();
            let submission = {
                let mut state = Self::lock(&epoch);
                // Checking the selected files never owns the native chooser.
                state.picker_open = false;
                (!paths.is_empty()).then(|| Self::claim(&mut state, paths.clone(), bucket))
            };
            wake();
            if let Some(submission) = submission {
                let _ = tx.send((submission, classify(&paths, &check)));
                wake();
            }
        });
    }
    /// Starts a new epoch, discarding everything still being checked. Returns how many
    /// paths that was.
    fn cancel(&mut self) -> usize {
        let mut state = Self::lock(&self.epoch);
        state.generation += 1;
        state.pending.clear();
        std::mem::take(&mut state.checking)
    }
    /// Finished checks of the current epoch; stale ones were already counted as discarded.
    fn drain(&mut self) -> Vec<Intake> {
        let mut fresh = Vec::new();
        while let Ok((submission, mut intake)) = self.rx.try_recv() {
            let mut state = Self::lock(&self.epoch);
            let Some(pending) = state.pending.remove(&submission) else {
                continue;
            };
            state.checking -= pending.paths.len();
            drop(state);
            intake
                .accepted
                .retain(|path| !pending.reassigned.contains(path));
            intake.bucket = pending.bucket;
            fresh.push(intake);
        }
        fresh
    }
}

struct AvailableLink {
    link: Link,
    persistent: bool,
    deadline: Instant,
}

trait ClipboardBackend {
    fn copy(&mut self, text: &str, sensitive: bool) -> bool;
    fn paste(&mut self) -> Option<String>;
}

/// Lazy OS clipboard wrapper so startup spawns no clipboard thread on Linux.
/// Drops its handle on error so a later retry reopens the clipboard cleanly.
#[derive(Default)]
struct SystemClipboard {
    inner: Option<arboard::Clipboard>,
}

impl ClipboardBackend for SystemClipboard {
    fn copy(&mut self, text: &str, sensitive: bool) -> bool {
        if self.inner.is_none() {
            self.inner = arboard::Clipboard::new().ok();
        }
        let Some(cb) = &mut self.inner else {
            return false;
        };
        let result = {
            #[cfg(target_os = "windows")]
            {
                use arboard::SetExtWindows;
                if sensitive {
                    cb.set().exclude_from_monitoring().text(text)
                } else {
                    cb.set_text(text)
                }
            }
            #[cfg(target_os = "linux")]
            {
                use arboard::SetExtLinux;
                if sensitive {
                    cb.set().exclude_from_history().text(text)
                } else {
                    cb.set_text(text)
                }
            }
            #[cfg(not(any(target_os = "windows", target_os = "linux")))]
            {
                let _ = sensitive;
                cb.set_text(text)
            }
        };
        if result.is_err() {
            self.inner = None;
            false
        } else {
            true
        }
    }

    fn paste(&mut self) -> Option<String> {
        if self.inner.is_none() {
            self.inner = arboard::Clipboard::new().ok();
        }
        match self.inner.as_mut()?.get_text() {
            Ok(text) => Some(text),
            Err(_) => {
                self.inner = None;
                None
            }
        }
    }
}

/// Interactive single-line text field state (character indices).
#[derive(Clone, Copy, Default)]
struct FieldEdit {
    cursor: usize,
    anchor: usize,
    scroll_x: f32,
    text_x: f32,
}

impl FieldEdit {
    fn set_caret(&mut self, pos: usize) {
        self.cursor = pos;
        self.anchor = pos;
    }
    fn selection(&self) -> (usize, usize) {
        (self.cursor.min(self.anchor), self.cursor.max(self.anchor))
    }
    fn has_selection(&self) -> bool {
        self.cursor != self.anchor
    }
    fn clamp(&mut self, text: &str) {
        let len = text.chars().count();
        self.cursor = self.cursor.min(len);
        self.anchor = self.anchor.min(len);
    }
    fn delete_selection(&mut self, text: &mut String) -> bool {
        self.clamp(text);
        if !self.has_selection() {
            return false;
        }
        let (a, b) = self.selection();
        let start = byte_index(text, a);
        let end = byte_index(text, b);
        text.replace_range(start..end, "");
        self.set_caret(a);
        true
    }
    fn insert(&mut self, text: &mut String, s: &str) {
        self.delete_selection(text);
        let clean: String = s.chars().filter(|c| !c.is_control()).collect();
        if clean.is_empty() {
            return;
        }
        let idx = byte_index(text, self.cursor);
        text.insert_str(idx, &clean);
        self.set_caret(self.cursor + clean.chars().count());
    }
    fn selected_text<'a>(&self, text: &'a str) -> &'a str {
        let len = text.chars().count();
        let (a, b) = (
            self.cursor.min(self.anchor).min(len),
            self.cursor.max(self.anchor).min(len),
        );
        &text[byte_index(text, a)..byte_index(text, b)]
    }
}

fn byte_index(s: &str, char_idx: usize) -> usize {
    s.char_indices()
        .nth(char_idx)
        .map_or(s.len(), |(byte_idx, _)| byte_idx)
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Focus {
    Pin,
    Cfg,
    DropZone,
    ResumeWaiting,
    ReviewHeld,
    KeepHeld,
    HeldPrimary,
    Unit(usize),
    Row(Uuid),
    ShowOlder,
    ClearQueue,
    Field(usize),
    Remember,
    Connect,
    UseSaved,
    Stop,
    CloseConfirm,
    CloseKeep,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TrashAction {
    Delete,
    Forget,
}

#[derive(Clone, Debug)]
enum Action {
    TogglePin,
    ToggleCfg,
    DropClick,
    ResumeWaiting,
    ReviewHeld(Option<Bucket>),
    KeepHeld,
    HeldPrimary,
    UnitClick(usize, bool),
    RowClick(Uuid),
    RowNew(Uuid),
    RowArmDelete(Uuid),
    RowConfirmDelete(Uuid),
    ShowOlder,
    ClearQueue,
    FocusField(usize, f32),
    ToggleRemember,
    Connect,
    UseSaved,
    Stop,
    CloseConfirm,
    CloseKeep,
    Scrollbar {
        thumb_y: f32,
        thumb_h: f32,
        drag: ScrollDrag,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum HitView {
    Main,
    Settings,
    HeldReview,
    Modal,
    Fatal,
}

struct HitRegion {
    rect: Rect,
    action: Option<Action>,
    right_action: Option<Action>,
    tooltip: Option<String>,
    cursor: CursorIcon,
}

struct HeldReview {
    target: Option<Bucket>,
    files: Vec<(PathBuf, Bucket)>,
    heading: String,
    scroll: f32,
    max_scroll: f32,
    layout: Option<HeldReviewLayout>,
}

struct HeldReviewLayout {
    width: f32,
    scale: f32,
    /// Origin labels use the subdued color. File paths use the main text color.
    lines: Vec<(String, bool)>,
}

#[derive(Clone, Copy, Debug)]
enum ScrollPane {
    History,
    Settings,
    HeldReview,
}

#[derive(Clone, Copy, Debug)]
struct ScrollDrag {
    pane: ScrollPane,
    grab_offset: f32,
    track_y: f32,
    travel: f32,
    max_scroll: f32,
}

impl ScrollDrag {
    fn position(self, y: f32) -> f32 {
        ((y - self.grab_offset - self.track_y) / self.travel).clamp(0.0, 1.0) * self.max_scroll
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UserEvent {
    Wake,
    #[cfg(target_os = "linux")]
    ThemeDark(bool),
}

pub struct App {
    worker: Option<Handle>,
    wake: Arc<dyn Fn() + Send + Sync>,
    clipboard: Box<dyn ClipboardBackend>,
    items: Vec<Item>,
    links: HashMap<Uuid, AvailableLink>,
    queue: Vec<PathBuf>,
    bucket: String,
    key_id: String,
    key: String,
    fields: [FieldEdit; 3],
    remember: bool,
    connected: Option<String>,
    connected_bucket_id: Option<String>,
    /// False once startup or settings confirms no key is stored in the OS credential store (O2-4).
    saved_key_available: bool,
    busy: bool,
    message: String,
    fatal: Option<String>,
    minutes: u32,
    unit: usize,
    amounts: [u32; 3],
    pinned: bool,
    pin_dirty: bool,
    /// True only when running on native Wayland without X11/XWayland.
    wayland_session: bool,
    settings: bool,
    auto_connect: bool,
    /// Copy the links signed by the running command when it finishes.
    copy_after: bool,
    /// Items that received a new link during the running command.
    signed: Vec<Uuid>,
    /// Earlier links included only if the current resume creates a usable new link.
    carried: Vec<Uuid>,
    /// A link from the running command could not be saved in the keychain.
    session_only_notice: bool,
    /// A Connect command is running; settings open if it ends unconnected.
    connecting: bool,
    /// An offline RecoverLink lookup is running; header shows keychain check instead of connecting.
    recovering_key: bool,
    /// Uploaded files to link in the next Upload/SignBatch (explicit click or armed resume).
    resume_now: Vec<Uuid>,
    /// Exactly the unsigned files of an outage- or rejection-interrupted batch (or an offline
    /// click); they resume on reconnect to their bucket or the next drop. Stopped batches never
    /// land here, and IDs leave once no longer pending (S4-2, O4-4).
    resume_later: Vec<Uuid>,
    /// Links the interrupted batch already created; the resumed command copies them again with
    /// the rest, so one clipboard result holds the whole drop (S3-1).
    resume_carry: Vec<Uuid>,
    /// Paths a batch handed back, tagged with the bucket they were sent to; they upload only
    /// there unless the owner clicks to send them to the connected bucket (S4-1).
    held: Vec<(PathBuf, Bucket)>,
    held_review: Option<HeldReview>,
    /// Bucket of the active batch, which tags any paths returned by the worker.
    dispatch_bucket: Option<Bucket>,
    active_signing: HashSet<Uuid>,
    /// Batch-link dismissals queued while the worker is busy, flushed on idle (O3-2/S3-2).
    pending_dismiss: Vec<Uuid>,
    /// Files were dropped while offline: try the saved key once before asking.
    retry_saved: bool,
    /// The footer message reports a failure (drawn in red).
    alert: bool,
    /// `stop` was pressed; the batch summary replaces the "Stopping" line.
    stopping: bool,
    /// Waiting files discarded by `stop`, reported when the batch ends.
    discarded: usize,
    /// Dropped or chosen paths come back here after off-thread checks.
    inbox: Inbox,
    /// An outage stopped the last batch; the queue waits for a click or a new drop.
    paused: bool,
    /// The footer still shows the "Stopping" line, to be replaced by the outcome.
    stop_line: bool,
    /// Links copied by the last command, shown in success colour before any problem.
    copied: String,
    flashed: Option<(HashSet<Uuid>, Instant)>,
    delete_armed: Option<(Uuid, Instant)>,
    close_confirmation: bool,
    closing: bool,
    allow_close: bool,
    visible_count: usize,
    anchor: (i64, Instant),
    clock_untrusted: bool,
    smoke: bool,
    smoke_seconds: u64,

    // UI interaction & redraw state
    dark_mode: bool,
    pointer: Option<Pos>,
    mouse_down: bool,
    dragging_field: Option<usize>,
    scroll_drag: Option<ScrollDrag>,
    hovered_files: usize,
    pending_drops: Vec<PathBuf>,
    list_scroll: f32,
    list_max_scroll: f32,
    list_rect: Rect,
    settings_scroll: f32,
    settings_max_scroll: f32,
    settings_rect: Rect,
    settings_content_h: f32,
    settings_focus_y: HashMap<Focus, (f32, f32)>,
    focus: Option<Focus>,
    modifiers: Modifiers,
    hits: Vec<HitRegion>,
    hits_view: HitView,
    last_hover_idx: Option<usize>,
    tooltip_key: Option<String>,
    tooltip_since: Instant,
    tooltip_shown: bool,
    tooltip_first_line: usize,
    tooltip_last_start: usize,
    last_painted_progress: u64,
    next_link_tick: Option<Instant>,
    frame_nr: u64,
    last_cursor: CursorIcon,
}

impl App {
    /// The app state without window styling (also used by tests).
    fn create(
        storage: Result<(Store, Journal), String>,
        smoke: bool,
        wake: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        let mut app = Self {
            worker: None,
            wake: wake.clone(),
            clipboard: Box::new(SystemClipboard::default()),
            items: vec![],
            links: HashMap::new(),
            queue: vec![],
            bucket: "shared-tmp".into(),
            key_id: String::new(),
            key: String::new(),
            fields: [FieldEdit::default(); 3],
            remember: true,
            connected: None,
            connected_bucket_id: None,
            saved_key_available: true,
            busy: true,
            message: String::new(),
            fatal: None,
            minutes: 1440,
            unit: 2,
            amounts: [30, 1, 1],
            pinned: false,
            pin_dirty: false,
            wayland_session: false,
            settings: false,
            auto_connect: !smoke,
            copy_after: false,
            signed: Vec::new(),
            carried: Vec::new(),
            session_only_notice: false,
            connecting: false,
            recovering_key: false,
            resume_now: Vec::new(),
            resume_later: Vec::new(),
            resume_carry: Vec::new(),
            held: Vec::new(),
            held_review: None,
            dispatch_bucket: None,
            active_signing: HashSet::new(),
            pending_dismiss: Vec::new(),
            retry_saved: false,
            alert: false,
            stopping: false,
            discarded: 0,
            inbox: Inbox::new(),
            paused: false,
            stop_line: false,
            copied: String::new(),
            flashed: None,
            delete_armed: None,
            close_confirmation: false,
            closing: false,
            allow_close: false,
            visible_count: 100,
            anchor: (chrono::Utc::now().timestamp(), Instant::now()),
            clock_untrusted: false,
            smoke,
            smoke_seconds: std::env::var("TEMPSHARE_SMOKE_SECONDS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(2)
                .clamp(1, 60),
            dark_mode: true,
            pointer: None,
            mouse_down: false,
            dragging_field: None,
            scroll_drag: None,
            hovered_files: 0,
            pending_drops: Vec::new(),
            list_scroll: 0.0,
            list_max_scroll: 0.0,
            list_rect: Rect::default(),
            settings_scroll: 0.0,
            settings_max_scroll: 0.0,
            settings_rect: Rect::default(),
            settings_content_h: 0.0,
            settings_focus_y: HashMap::new(),
            focus: None,
            modifiers: Modifiers::default(),
            hits: Vec::new(),
            hits_view: HitView::Main,
            last_hover_idx: None,
            tooltip_key: None,
            tooltip_since: Instant::now(),
            tooltip_shown: false,
            tooltip_first_line: 0,
            tooltip_last_start: 0,
            last_painted_progress: 0,
            next_link_tick: None,
            frame_nr: 0,
            last_cursor: CursorIcon::Default,
        };
        match storage {
            Ok((store, journal)) => {
                app.bucket = journal.bucket_name.clone();
                app.fields[0].set_caret(app.bucket.chars().count());
                app.items = journal.items.clone();
                app.worker = Some(worker::start(store, journal, move || wake()));
            }
            Err(error) => {
                app.fatal = Some(error);
                app.busy = false;
            }
        }
        app
    }

    fn palette(&self) -> Palette {
        if self.dark_mode { DARK } else { LIGHT }
    }

    fn current_progress(&self) -> u64 {
        self.worker
            .as_ref()
            .map_or(0, |w| w.progress.load(Ordering::Relaxed))
    }

    fn send(&mut self, command: Command) -> bool {
        if self.busy || self.fatal.is_some() || self.closing {
            return false;
        }
        let Some(worker) = &self.worker else {
            return false;
        };
        let Some(sender) = worker.commands.as_ref() else {
            return false;
        };
        worker.cancel.reset();
        let connect = matches!(command, Command::Connect { .. });
        let recovering = matches!(command, Command::RecoverLink(_));
        let batch = matches!(command, Command::Upload { .. } | Command::SignBatch { .. });
        let signing = match &command {
            Command::Upload { resume, .. } | Command::SignBatch { ids: resume, .. } => {
                resume.iter().copied().collect()
            }
            Command::Retry(id, _) | Command::NewLink(id, _) => HashSet::from([*id]),
            _ => HashSet::new(),
        };
        // Dismissing a link prompt is silent: keep the last batch's outcome visible (O4-3).
        let silent = matches!(command, Command::DismissPendingSign(_));
        if sender.try_send(command).is_ok() {
            self.finish_held_review(false);
            self.dispatch_bucket = if batch { self.connected_bucket() } else { None };
            self.active_signing = signing;
            self.busy = true;
            self.connecting = connect;
            self.recovering_key = recovering;
            if !silent {
                self.message.clear();
                self.alert = false;
                self.copied.clear();
            }
            self.signed.clear();
            self.carried.clear();
            self.session_only_notice = false;
            true
        } else {
            self.message = "The worker stopped. Restart TempShare to recover.".into();
            self.alert = true;
            false
        }
    }

    /// Messages within one command accumulate, so notes are not lost; a worker message
    /// replaces a "Stopping" line, since it carries the batch outcome.
    fn append(&mut self, text: String, error: bool) {
        if self.message.is_empty() || std::mem::take(&mut self.stop_line) {
            self.message = text;
            self.alert = error;
        } else {
            self.message.push(' ');
            self.message.push_str(&text);
            self.alert |= error;
        }
    }

    /// Replaces the footer with guidance or a confirmation (not an error).
    fn tell(&mut self, text: impl Into<String>) {
        self.message = text.into();
        self.alert = false;
        self.copied.clear();
        self.stop_line = false;
    }

    fn events(&mut self) -> bool {
        let events: Vec<_> = self
            .worker
            .as_ref()
            .map(|w| w.events.try_iter().collect())
            .unwrap_or_default();
        let mut changed = !events.is_empty();
        for event in events {
            self.handle(event);
        }
        changed |= self.after_events();
        changed
    }

    fn current_hit_view(&self) -> HitView {
        if self.close_confirmation {
            HitView::Modal
        } else if self.fatal.is_some() {
            HitView::Fatal
        } else if self.held_review.is_some() {
            HitView::HeldReview
        } else if self.settings {
            HitView::Settings
        } else {
            HitView::Main
        }
    }

    fn clear_hits(&mut self) {
        self.hits.clear();
        self.last_hover_idx = None;
        self.mouse_down = false;
        self.dragging_field = None;
        self.scroll_drag = None;
        self.tooltip_key = None;
        self.tooltip_shown = false;
    }

    fn set_settings(&mut self, open: bool) {
        if self.settings != open {
            self.settings = open;
            self.focus = None;
            self.clear_hits();
        }
    }

    fn dismiss_close_confirm(&mut self) {
        self.close_confirmation = false;
        self.focus = None;
        self.clear_hits();
    }

    fn all_pending_sign_items(&self) -> Vec<Uuid> {
        self.items
            .iter()
            .filter(|i| {
                i.pending_sign
                    && i.state == State::Uploaded
                    && i.version_id.is_some()
                    && !i.has_recoverable_key()
                    && !self.pending_dismiss.contains(&i.id)
            })
            .map(|i| i.id)
            .collect()
    }

    fn matching_pending_sign_items(&self) -> Vec<Uuid> {
        let (Some(bid), Some(bname)) = (&self.connected_bucket_id, &self.connected) else {
            return Vec::new();
        };
        self.items
            .iter()
            .filter(|i| {
                i.pending_sign
                    && i.state == State::Uploaded
                    && i.version_id.is_some()
                    && !i.has_recoverable_key()
                    && !self.pending_dismiss.contains(&i.id)
                    && i.bucket_id == *bid
                    && i.bucket_name == *bname
            })
            .map(|i| i.id)
            .collect()
    }

    /// Hide files the worker is already signing while keeping older stopped files actionable.
    fn actionable_pending_sign_items(&self) -> Vec<Uuid> {
        let mut ids = if self.connected.is_some() {
            self.matching_pending_sign_items()
        } else {
            self.all_pending_sign_items()
        };
        ids.retain(|id| !self.active_signing.contains(id));
        ids
    }

    fn use_saved_enabled(&self) -> bool {
        !self.busy && self.saved_key_available
    }

    fn connected_bucket(&self) -> Option<Bucket> {
        Some((self.connected_bucket_id.clone()?, self.connected.clone()?))
    }

    fn hold_paths(&mut self, paths: Vec<PathBuf>, bucket: Bucket) {
        let held = std::mem::take(&mut self.held);
        let mut seen = HashSet::new();
        self.held = paths
            .into_iter()
            .map(|path| (path, bucket.clone()))
            .chain(held)
            .filter(|entry| seen.insert(entry.clone()))
            .collect();
    }

    /// Moves handed-back paths into the queue once their original bucket is connected.
    fn release_held(&mut self) {
        let Some(here) = self.connected_bucket() else {
            return;
        };
        let (back, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held)
            .into_iter()
            .partition(|(_, bucket)| *bucket == here);
        self.held = keep;
        if !back.is_empty() {
            let mut seen = HashSet::new();
            let back = back
                .into_iter()
                .map(|(path, _)| path)
                .filter(|path| seen.insert(path.clone()))
                .collect();
            self.queue = merge_back(back, std::mem::take(&mut self.queue));
        }
    }

    /// Arms the interrupted batch's files that belong to the connected bucket.
    fn arm_resume(&mut self) {
        let matching = self.matching_pending_sign_items();
        let (now, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.resume_later)
            .into_iter()
            .partition(|id| matching.contains(id));
        self.resume_later = later;
        push_unique(&mut self.resume_now, now);
    }

    /// The armed files that can be linked on the connected bucket now.
    fn take_resume(&mut self) -> Vec<Uuid> {
        let matching = self.matching_pending_sign_items();
        std::mem::take(&mut self.resume_now)
            .into_iter()
            .filter(|id| matching.contains(id))
            .collect()
    }

    fn forget_resume(&mut self) {
        self.resume_now.clear();
        self.resume_later.clear();
        self.resume_carry.clear();
    }

    fn carry_links_for_connected_bucket(&mut self) {
        let Some((bucket_id, bucket_name)) = self.connected_bucket() else {
            return;
        };
        let items = &self.items;
        self.resume_carry.retain(|id| {
            let Some(item) = items
                .iter()
                .find(|item| item.id == *id && item.state == State::Ready)
            else {
                return false;
            };
            if item.bucket_id == bucket_id && item.bucket_name == bucket_name {
                self.carried.push(*id);
                false
            } else {
                true
            }
        });
    }

    fn clear_pending_work(&mut self) {
        self.queue.clear();
        self.held.clear();
        let ids = self.actionable_pending_sign_items();
        if !ids.is_empty() {
            self.resume_now.retain(|id| !ids.contains(id));
            self.resume_later.retain(|id| !ids.contains(id));
            self.prune_resume_carry();
            if !self.busy {
                let _ = self.send(Command::DismissPendingSign(ids));
            } else {
                // Queue dismissal so clicking `clear` while busy is never a silent no-op (O3-2/S3-2).
                for id in ids {
                    if !self.pending_dismiss.contains(&id) {
                        self.pending_dismiss.push(id);
                    }
                }
            }
        }
    }

    fn prune_resume_carry(&mut self) {
        if self.resume_carry.is_empty() {
            return;
        }
        let pending_buckets: HashSet<_> = self
            .items
            .iter()
            .filter(|item| {
                self.resume_now.contains(&item.id) || self.resume_later.contains(&item.id)
            })
            .map(|item| (&item.bucket_id, &item.bucket_name))
            .collect();
        self.resume_carry.retain(|id| {
            self.items.iter().any(|item| {
                item.id == *id
                    && item.state == State::Ready
                    && pending_buckets.contains(&(&item.bucket_id, &item.bucket_name))
            })
        });
    }

    /// Applies one worker event (also used by tests).
    fn handle(&mut self, event: Event) {
        match event {
            Event::BatchFile(id) => {
                self.active_signing.insert(id);
            }
            Event::Items(items) => {
                let pending = |id: &Uuid| items.iter().any(|i| i.id == *id && i.pending_sign);
                self.pending_dismiss.retain(pending);
                self.resume_now.retain(pending);
                self.resume_later.retain(pending);
                self.items = items;
                self.prune_resume_carry();
            }
            Event::Link(id, link, persistent) => {
                if self.busy {
                    self.signed.push(id);
                    self.session_only_notice |= !persistent;
                }
                let remaining = (link.expires_at - chrono::Utc::now().timestamp()).max(0) as u64;
                self.links.insert(
                    id,
                    AvailableLink {
                        link,
                        persistent,
                        deadline: Instant::now() + Duration::from_secs(remaining),
                    },
                );
                self.recompute_link_tick(Instant::now());
            }
            Event::RemoveLink(id) => {
                self.links.remove(&id);
                self.resume_carry.retain(|carried| *carried != id);
                self.carried.retain(|carried| *carried != id);
                self.recompute_link_tick(Instant::now());
            }
            Event::Connection(bucket) => {
                if self
                    .held_review
                    .as_ref()
                    .is_some_and(|review| bucket != review.target)
                {
                    self.finish_held_review(false);
                }
                if let Some(previous) = self.connected_bucket()
                    && bucket.as_ref() != Some(&previous)
                {
                    self.submit_pending_drops();
                    let waiting = std::mem::take(&mut self.queue);
                    self.hold_paths(waiting, previous);
                }
                if let Some((bucket_id, bucket_name)) = bucket {
                    // Clear the entered application key only once connection succeeds.
                    self.key.clear();
                    self.fields[2].set_caret(0);
                    self.set_settings(false);
                    self.paused = false;
                    self.connected_bucket_id = Some(bucket_id);
                    self.connected = Some(bucket_name);
                    // An interrupted batch resumes only on its own bucket, so old and new files
                    // sign into one clipboard copy (S3-1, O2-1); other buckets' files wait.
                    let armed = std::mem::take(&mut self.resume_now);
                    push_unique(&mut self.resume_later, armed);
                    self.arm_resume();
                    self.release_held();
                } else {
                    self.connected_bucket_id = None;
                    self.connected = None;
                }
            }
            Event::SavedKey(available) => {
                self.saved_key_available = available;
            }
            Event::Busy(busy) => {
                self.busy = busy;
                if !busy && std::mem::take(&mut self.stopping) {
                    if std::mem::take(&mut self.stop_line) {
                        self.message = "Stopped.".into();
                    }
                    let discarded = std::mem::take(&mut self.discarded);
                    if discarded > 0 {
                        self.message.push_str(&format!(
                            " {discarded} waiting file{} discarded.",
                            plural(discarded)
                        ));
                    }
                }
                if !busy {
                    self.dispatch_bucket = None;
                    self.active_signing.clear();
                    self.recovering_key = false;
                    if std::mem::take(&mut self.connecting)
                        && self.connected.is_none()
                        && !self.closing
                    {
                        self.set_settings(true);
                    }
                    self.finish_copy();
                    if std::mem::take(&mut self.session_only_notice) {
                        // After the batch counts, which matter most; rows show `~` too.
                        self.append(
                            "The keychain is unavailable, so new links are kept for this session only."
                                .into(),
                            false,
                        );
                    }
                }
            }
            Event::Message(message) => self.append(message, false),
            Event::Error(message) => self.append(message, true),
            Event::Requeue(paths, _, epoch) if epoch != self.inbox.generation() => {
                // A handback from a batch the user stopped: those files stay discarded.
                self.discarded += paths.len();
            }
            Event::Requeue(paths, pause, _) => {
                // A handback no longer arms any link resume: only BatchInterrupted names the
                // files to resume (N4-2, O4-4). Paths stay bound to their bucket (S4-1).
                match self
                    .dispatch_bucket
                    .clone()
                    .or_else(|| self.connected_bucket())
                {
                    Some(bucket) => {
                        if self.connected_bucket().as_ref() == Some(&bucket) {
                            self.queue.retain(|path| !paths.contains(path));
                        }
                        self.hold_paths(paths, bucket);
                    }
                    None => self.queue = merge_back(paths, std::mem::take(&mut self.queue)),
                }
                if pause {
                    self.paused = true;
                } else {
                    self.set_settings(true);
                }
            }
            Event::BatchInterrupted { pause, epoch, ids } => {
                // Ignore stale signals from batches superseded by Stop (S2-2).
                if epoch == self.inbox.generation() {
                    if !ids.is_empty() {
                        // Links this command already created go out again with the rest.
                        let done = self.carried.iter().chain(&self.signed).copied().collect();
                        push_unique(&mut self.resume_carry, done);
                    }
                    push_unique(&mut self.resume_later, ids);
                    if pause {
                        self.paused = true;
                    } else {
                        self.set_settings(true);
                    }
                }
            }
            Event::Fatal(error) => {
                self.fatal = Some(error);
                if !self.close_confirmation {
                    self.focus = None;
                    self.clear_hits();
                }
            }
        }
    }

    fn after_events(&mut self) -> bool {
        let mut changed = false;
        let now = chrono::Utc::now().timestamp();
        match clock_drift(
            now,
            self.anchor.0 + self.anchor.1.elapsed().as_secs() as i64,
        ) {
            // Links are checked against wall time, so a forward jump (sleep, NTP) only
            // shortens them; re-anchor. A backward jump could extend them; stop trusting.
            Drift::Forward => self.anchor = (now, Instant::now()),
            Drift::Backward => {
                if !self.clock_untrusted {
                    self.clock_untrusted = true;
                    changed = true;
                }
            }
            Drift::Steady => {}
        }
        for intake in self.inbox.drain() {
            self.enqueue(intake);
            changed = true;
        }
        changed
    }

    /// Runs whenever the worker is idle: reconnect with the saved key once, then drain the queue.
    fn advance(&mut self) -> bool {
        if self.busy || self.closing || self.close_confirmation || self.fatal.is_some() {
            return false;
        }
        if self.auto_connect || self.retry_saved {
            self.auto_connect = false;
            self.retry_saved = false;
            if self.connected.is_none() {
                let bucket = self.bucket.trim().to_owned();
                if !self.send(Command::Connect {
                    credentials: None,
                    bucket,
                    remember: true,
                }) {
                    self.set_settings(true);
                }
                return true;
            }
        }
        if !self.pending_dismiss.is_empty() {
            let ids = std::mem::take(&mut self.pending_dismiss);
            if !self.send(Command::DismissPendingSign(ids.clone())) {
                self.pending_dismiss = ids;
            }
            return true;
        }
        if self.connected.is_some() && !self.queue.is_empty() && !self.paused {
            // One command takes at most 100 files; the rest go in the next one.
            let paths: Vec<PathBuf> = self.queue.iter().take(MAX_QUEUE).cloned().collect();
            let sent = paths.len();
            // When resuming an outage with both unsigned uploads and waiting files, combine
            // them into ONE Command::Upload so Phase 2 signs and copies every link together (O2-1).
            let resume = self.take_resume();
            // Keep a "skipped …" note from the drop visible through the upload.
            let (note, alert) = (std::mem::take(&mut self.message), self.alert);
            if self.send(Command::Upload {
                paths,
                resume: resume.clone(),
                minutes: self.minutes,
                epoch: self.inbox.generation(),
            }) {
                self.queue.drain(..sent);
                self.copy_after = true;
                if !resume.is_empty() {
                    self.carry_links_for_connected_bucket();
                }
            } else {
                push_unique(&mut self.resume_now, resume);
            }
            if self.message.is_empty() {
                self.message = note;
                self.alert = alert;
            }
            return true;
        }
        if self.connected.is_some() && !self.resume_now.is_empty() && !self.paused {
            let ids = self.take_resume();
            if ids.is_empty() {
                return false;
            }
            if self.send(Command::SignBatch {
                ids: ids.clone(),
                minutes: self.minutes,
                epoch: self.inbox.generation(),
            }) {
                self.copy_after = true;
                self.carry_links_for_connected_bucket();
                return true;
            }
            push_unique(&mut self.resume_now, ids);
        }
        false
    }

    /// Copies new links and any links from an earlier part of the resumed batch.
    fn finish_copy(&mut self) {
        let signed = std::mem::take(&mut self.signed);
        let carried = std::mem::take(&mut self.carried);
        if !std::mem::take(&mut self.copy_after) || signed.is_empty() {
            return;
        }
        let mut ready: Vec<(Uuid, String)> = Vec::new();
        let mut expired = 0usize;
        let include_carried = self
            .items
            .iter()
            .any(|item| signed.contains(&item.id) && self.valid_link(item.id).is_some());
        for item in &self.items {
            if !signed.contains(&item.id) && !(include_carried && carried.contains(&item.id)) {
                continue;
            }
            if let Some(l) = self.valid_link(item.id) {
                ready.push((item.id, l.link.url.clone()));
            } else {
                expired += 1;
            }
        }
        if !ready.is_empty() {
            let joined = ready
                .iter()
                .map(|(_, url)| url.as_str())
                .collect::<Vec<_>>()
                .join("\n");
            if self.clipboard.copy(&joined, true) {
                self.copied = match ready.len() {
                    1 => "Link copied.".to_owned(),
                    n => format!("{n} links copied, one per line."),
                };
                self.flashed = Some((
                    ready.into_iter().map(|(id, _)| id).collect(),
                    Instant::now(),
                ));
            } else {
                self.append(CLIPBOARD_FAILED.into(), true);
            }
        }
        if expired > 0 {
            self.append(
                format!(
                    "{expired} link{} expired before copying; click to renew.",
                    plural(expired)
                ),
                true,
            );
        }
    }

    /// Checks paths off the UI thread (metadata can stall on network or removable drives).
    fn intake(&mut self, paths: Vec<PathBuf>) {
        let wake = self.wake.clone();
        let bucket = self.connected_bucket();
        self.inbox.submit(paths, bucket, check_path, move || wake());
    }

    fn accept_drop(&mut self, path: PathBuf) {
        self.hovered_files = 0;
        if !self.close_confirmation && !self.closing && self.fatal.is_none() {
            self.finish_held_review(false);
            self.pending_drops.push(path);
        }
    }

    fn submit_pending_drops(&mut self) {
        let paths = std::mem::take(&mut self.pending_drops);
        self.intake(paths);
    }

    /// Queues usable files and names the ones skipped, so one folder or oversized file never
    /// costs the rest of the drop.
    fn enqueue(&mut self, intake: Intake) {
        let mut skipped = intake.skipped;
        if let Some(bucket) = intake.bucket
            && self.connected_bucket().as_ref() != Some(&bucket)
        {
            self.hold_paths(intake.accepted, bucket);
            self.note_skipped(&skipped);
            return;
        }
        let mut added = 0;
        for path in intake.accepted {
            if self.queue.len() >= MAX_QUEUE {
                skipped.push(format!("{} (queue full: 100 files)", display_name(&path)));
            } else if !self.queue.contains(&path) {
                self.queue.push(path);
                added += 1;
            }
        }
        self.note_skipped(&skipped);
        if added > 0 {
            self.paused = false;
            self.release_held();
            self.arm_resume();
        }
        if added > 0 && self.connected.is_none() && !self.connecting && !self.busy {
            // Try the saved key once (the network may be back); settings open if it fails.
            self.retry_saved = true;
        }
    }

    fn note_skipped(&mut self, skipped: &[String]) {
        if !skipped.is_empty() {
            self.message = match skipped.len() {
                1 => format!("Skipped {}.", skipped[0]),
                n => format!("Skipped {n} files: {} and more.", skipped[0]),
            };
            self.alert = true;
            self.copied.clear();
        }
    }

    fn choose_files(&mut self) {
        let wake = self.wake.clone();
        let bucket = self.connected_bucket();
        self.inbox.pick(bucket, move || wake());
    }

    /// What the footer shows: a standing note (own line), what worked, and the message.
    fn footer_parts(&self) -> FooterParts {
        let note = self.history_note();
        if self.clock_untrusted {
            return FooterParts {
                note,
                copied: String::new(),
                line: CLOCK_MESSAGE.to_owned(),
                tone: Tone::Alert,
            };
        }
        if self.closing {
            return FooterParts {
                note,
                copied: String::new(),
                line: "Stopping safely…".to_owned(),
                tone: Tone::Info,
            };
        }
        FooterParts {
            note,
            copied: self.copied.clone(),
            line: self.message.clone(),
            tone: if self.alert { Tone::Alert } else { Tone::Info },
        }
    }

    /// Shown on its own footer line while history is near its size limit.
    fn history_note(&self) -> Option<String> {
        let live = self
            .items
            .iter()
            .filter(|i| i.state != State::Deleted)
            .count();
        (live > LARGE_HISTORY).then(|| format!("{live} files in history; delete old ones."))
    }

    /// Files queued in the UI, buffered from OS drop, still being checked, or in the running
    /// batch but not started.
    fn waiting(&self) -> usize {
        self.pending_intake()
            + self.held.len()
            + self
                .worker
                .as_ref()
                .map_or(0, |w| w.pending.load(Ordering::Relaxed))
    }

    fn pending_intake(&self) -> usize {
        self.queue.len() + self.pending_drops.len() + self.inbox.checking()
    }

    fn offline_waiting_detail(&self, waiting: usize) -> String {
        if self.held.is_empty() {
            return "uploads once you connect".into();
        }
        let held = self.held.len();
        if waiting > held {
            format!("{held} held, {} other waiting", waiting - held)
        } else {
            connection_hint(&self.held)
        }
    }

    fn valid_link_at(&self, id: Uuid, now_wall: i64, now_mono: Instant) -> Option<&AvailableLink> {
        if self.clock_untrusted {
            return None;
        }
        self.links
            .get(&id)
            .filter(|l| l.link.valid_at(now_wall) && now_mono < l.deadline)
    }

    fn valid_link(&self, id: Uuid) -> Option<&AvailableLink> {
        self.valid_link_at(id, chrono::Utc::now().timestamp(), Instant::now())
    }

    fn trash_state(&self, item: &Item) -> Result<TrashAction, &'static str> {
        let manageable = item.version_id.is_some() && !blocked(item);
        let local_only = item.version_id.is_none()
            && matches!(item.state, State::Queued | State::NeedsAttention);
        if matches!(
            item.state,
            State::Uploading | State::Signing | State::Deleting
        ) {
            Err("Wait for the current operation on this file to finish.")
        } else if !manageable && !local_only {
            Err("Retry first, so TempShare can check whether the upload reached B2.")
        } else if self.busy {
            Err(BUSY_MESSAGE)
        } else if manageable && self.connected.is_none() {
            Err("Connect to B2 to delete files.")
        } else if local_only {
            Ok(TrashAction::Forget)
        } else {
            Ok(TrashAction::Delete)
        }
    }

    fn resume_waiting(&mut self) {
        if self.busy {
            return;
        }
        let pending = self.actionable_pending_sign_items();
        if self.connected.is_none() {
            // The owner asked for these links: create them once their bucket reconnects, so
            // the toast is truthful (O2-1, S3-1).
            let links = !pending.is_empty();
            push_unique(&mut self.resume_later, pending);
            self.set_settings(true);
            self.tell(if links {
                "Connect to B2 to create links."
            } else {
                "Connect to B2 to upload the waiting files."
            });
        } else {
            self.paused = false;
            self.release_held();
            push_unique(&mut self.resume_now, pending);
        }
    }

    fn waiting_action(&self) -> bool {
        if self.busy {
            return false;
        }
        !self.actionable_pending_sign_items().is_empty()
            || (self.paused && !self.queue.is_empty())
            || self
                .connected_bucket()
                .is_some_and(|here| self.held.iter().any(|(_, bucket)| *bucket == here))
    }

    fn open_held_review(&mut self, target: Option<Bucket>) {
        if self.busy || self.connected_bucket() != target {
            return;
        }
        let files: Vec<_> = self
            .held
            .iter()
            .filter(|(_, origin)| target.as_ref() != Some(origin))
            .take(if target.is_some() {
                MAX_QUEUE
            } else {
                self.held.len()
            })
            .cloned()
            .collect();
        if files.is_empty() {
            return;
        }
        let heading = target.as_ref().map_or_else(
            || connection_hint(&files),
            |bucket| format!("send to {}", bucket.1),
        );
        self.held_review = Some(HeldReview {
            target,
            files,
            heading,
            scroll: 0.0,
            max_scroll: 0.0,
            layout: None,
        });
        self.delete_armed = None;
        self.focus = Some(Focus::KeepHeld);
        self.clear_hits();
    }

    fn finish_held_review(&mut self, send: bool) {
        if let Some(review) = self.held_review.take() {
            self.focus = Some(Focus::ReviewHeld);
            self.clear_hits();
            if send && let Some(target) = review.target {
                self.reassign_held(target, review.files);
            }
        }
    }

    fn held_review_primary(&mut self) {
        if let Some(review) = &self.held_review {
            let offline = review.target.is_none();
            self.finish_held_review(!offline);
            if offline {
                self.set_settings(true);
            }
        }
    }

    fn reassign_held(&mut self, target: Bucket, files: Vec<(PathBuf, Bucket)>) {
        if self.busy
            || self.connected_bucket().as_ref() != Some(&target)
            || files.is_empty()
            || files.iter().any(|file| !self.held.contains(file))
        {
            self.tell("The waiting files or destination changed. Check the list and try again.");
            return;
        }
        self.submit_pending_drops();
        let through = self.inbox.last_submission();
        let mut seen = HashSet::new();
        let paths: Vec<_> = files
            .iter()
            .map(|(path, _)| path.clone())
            .filter(|path| seen.insert(path.clone()))
            .collect();
        if self.send(Command::Upload {
            paths,
            resume: Vec::new(),
            minutes: self.minutes,
            epoch: self.inbox.generation(),
        }) {
            // The queue and same-bucket handbacks can already contain dispatched paths.
            self.queue.retain(|path| !seen.contains(path));
            self.held.retain(|file| {
                !files.contains(file) && (file.1 != target || !seen.contains(&file.0))
            });
            self.inbox.consume_reassigned(through, &target, &seen);
            self.copy_after = true;
        }
    }

    fn step_unit(&mut self, index: usize, up: bool) {
        let unit = &UNITS[index];
        let amount = self.amounts[index];
        let next = if self.unit != index {
            amount
        } else {
            step(amount, unit, up)
        };
        self.unit = index;
        self.amounts[index] = next;
        self.minutes = next * unit.minutes;
    }

    fn use_saved(&mut self) {
        if self.busy {
            return;
        }
        self.send(Command::Connect {
            credentials: None,
            bucket: self.bucket.trim().into(),
            remember: self.remember,
        });
    }

    fn row_new(&mut self, id: Uuid) {
        if self.clock_untrusted {
            self.tell(CLOCK_MESSAGE);
            return;
        }
        let Some(item) = self.items.iter().find(|i| i.id == id) else {
            return;
        };
        if item.version_id.is_none() || blocked(item) || item.state == State::DeleteFailed {
            return;
        }
        if self.busy {
            self.tell(BUSY_MESSAGE);
        } else if self.connected.is_none() {
            self.set_settings(true);
            self.tell("Connect to B2 to create links.");
        } else if self.send(Command::NewLink(id, self.minutes)) {
            self.copy_after = true;
        }
    }

    fn row_arm_delete(&mut self, id: Uuid) {
        let Some(item) = self.items.iter().find(|i| i.id == id).cloned() else {
            return;
        };
        match self.trash_state(&item) {
            Err(reason) => self.tell(reason),
            Ok(_) => self.delete_armed = Some((id, Instant::now())),
        }
    }

    fn row_confirm_delete(&mut self, id: Uuid) {
        self.row_confirm_delete_at(id, Instant::now());
    }

    fn row_confirm_delete_at(&mut self, id: Uuid, now: Instant) {
        let Some(item) = self.items.iter().find(|i| i.id == id).cloned() else {
            return;
        };
        let Some((aid, at)) = self.delete_armed else {
            self.row_arm_delete(id);
            return;
        };
        let elapsed = now.saturating_duration_since(at);
        if aid != id || elapsed >= ARM {
            self.row_arm_delete(id);
            return;
        }
        // Ignore a confirm within ARM_MIN so an accidental double-click cannot delete (O2-2).
        if elapsed < ARM_MIN {
            return;
        }
        match self.trash_state(&item) {
            Err(reason) => self.tell(reason),
            Ok(action) => {
                self.delete_armed = None;
                self.send(match action {
                    TrashAction::Forget => Command::Forget(id),
                    TrashAction::Delete => Command::Delete(id),
                });
            }
        }
    }

    /// One click on a file: copy a live link, recover a locked keychain link, or make/retry one.
    fn activate(&mut self, item: &Item) {
        if self.clock_untrusted {
            self.tell(CLOCK_MESSAGE);
            return;
        }
        if item.state == State::DeleteFailed {
            self.delete_armed = Some((item.id, Instant::now()));
            self.tell("Click delete? to finish deleting this file.");
            return;
        }
        if item.source_changed {
            self.delete_armed = Some((item.id, Instant::now()));
            self.tell("Click remove? to clear it, then drop the file again.");
            return;
        }
        if item.state == State::Ready
            && let Some(link) = self.valid_link(item.id)
        {
            let url = link.link.url.clone();
            if self.clipboard.copy(&url, true) {
                self.tell(String::new());
                self.copied = "Link copied.".into();
                self.flashed = Some((HashSet::from([item.id]), Instant::now()));
            } else {
                self.tell(String::new());
                self.append(CLIPBOARD_FAILED.into(), true);
            }
            return;
        }
        if item.has_recoverable_key() {
            if self.busy {
                self.tell(BUSY_MESSAGE);
            } else if self.send(Command::RecoverLink(item.id)) {
                self.copy_after = true;
            }
            return;
        }
        if self.connected.is_none() {
            self.set_settings(true);
            self.tell("Connect to B2 to create links.");
            return;
        }
        let command = if retry_allowed(item) {
            Command::Retry(item.id, self.minutes)
        } else if item.version_id.is_some() && !blocked(item) {
            Command::NewLink(item.id, self.minutes)
        } else {
            return;
        };
        if self.busy {
            self.tell(BUSY_MESSAGE);
        } else if self.send(command) {
            self.copy_after = true;
        }
    }

    fn request_close(&mut self) {
        if self.allow_close || self.closing {
            return;
        }
        if self.busy || self.waiting() > 0 {
            self.finish_held_review(false);
            self.close_confirmation = true;
            self.clear_hits();
            self.focus = Some(Focus::CloseKeep);
        } else {
            self.begin_close();
        }
    }

    fn begin_close(&mut self) {
        self.closing = true;
        self.close_confirmation = false;
        self.clear_hits();
        if let Some(worker) = &mut self.worker {
            worker.cancel.cancel();
            if let Some(sender) = worker.commands.take()
                && !self.pending_dismiss.is_empty()
            {
                // There is at most one outstanding UI command. Queue this local-only save
                // behind it before disconnecting so the worker drains both during shutdown.
                let dismiss = std::mem::take(&mut self.pending_dismiss);
                if sender
                    .try_send(Command::DismissPendingSign(dismiss))
                    .is_err()
                {
                    self.message = "Could not save the cleared link prompts.".into();
                    self.alert = true;
                }
            }
        }
    }

    fn can_stop_worker(&self) -> bool {
        self.busy && (self.connected.is_some() || self.dispatch_bucket.is_some())
    }

    fn can_stop(&self) -> bool {
        !self.closing
            && !self.close_confirmation
            && !self.stopping
            && self.fatal.is_none()
            && (self.can_stop_worker()
                || !self.pending_drops.is_empty()
                || self.inbox.checking() > 0)
    }

    /// Discards files not yet recorded and interrupts a running share, if there is one.
    fn stop(&mut self) {
        if !self.can_stop() {
            return;
        }
        let stopping_worker = self.can_stop_worker();
        if stopping_worker && let Some(worker) = &self.worker {
            worker.cancel.cancel();
        }
        let waiting = self.waiting();
        self.discarded = std::mem::take(&mut self.queue).len()
            + std::mem::take(&mut self.pending_drops).len()
            + self.inbox.cancel();
        self.stopping = stopping_worker;
        self.retry_saved = false;
        if stopping_worker {
            self.discarded += std::mem::take(&mut self.held).len();
            self.paused = false;
            self.forget_resume();
            self.tell(if waiting == 0 {
                "Stopping. Uploaded files are kept.".to_owned()
            } else {
                format!(
                    "Stopping. {waiting} waiting file{} will not be uploaded.",
                    plural(waiting)
                )
            });
            self.stop_line = true;
        } else {
            let discarded = std::mem::take(&mut self.discarded);
            let mut message = format!(
                "Stopped. {discarded} waiting file{} discarded.",
                plural(discarded)
            );
            let held = self.held.len();
            if held > 0 {
                message.push_str(&format!(" {held} held file{} kept.", plural(held)));
            }
            self.tell(message);
        }
    }

    fn field_mut(&mut self, idx: usize) -> (&mut String, &mut FieldEdit, bool) {
        match idx {
            0 => (&mut self.bucket, &mut self.fields[0], false),
            1 => (&mut self.key_id, &mut self.fields[1], false),
            _ => (&mut self.key, &mut self.fields[2], true),
        }
    }

    fn connect_ready(&self) -> bool {
        !self.busy && !self.key_id.trim().is_empty() && !self.key.is_empty()
    }

    fn submit_connect(&mut self) {
        if !self.connect_ready() {
            return;
        }
        // Keep `self.key` in the input until `Event::Connection(Some(_))` arrives so a
        // wrong bucket name or transient error does not force re-pasting the secret.
        let credentials = Credentials {
            key_id: self.key_id.trim().into(),
            key: self.key.clone(),
        };
        self.send(Command::Connect {
            credentials: Some(credentials),
            bucket: self.bucket.trim().into(),
            remember: self.remember,
        });
    }

    /// Schedules the next wakeup for live links (expiry or minute/hour label boundary), or
    /// `None` once no live link remains so the idle loop sleeps with zero CPU.
    fn recompute_link_tick_at(&mut self, now_mono: Instant, now_wall: i64) {
        if self.clock_untrusted {
            self.next_link_tick = None;
            return;
        }
        let mut soonest: Option<Duration> = None;
        for link in self.links.values() {
            if !link.link.valid_at(now_wall) || now_mono >= link.deadline {
                continue;
            }
            let left_mono = link.deadline.saturating_duration_since(now_mono);
            let left_secs = (link.link.expires_at - now_wall).max(1) as u64;
            // Refresh at exact expiry, or at the next label step (every <=30 s under 1 h,
            // every <=60 s otherwise) so both countdown text and fuse bar stay accurate.
            let step_secs = if left_secs <= 3600 {
                (left_secs % 60).clamp(1, 30)
            } else {
                60
            };
            let wait = left_mono
                .min(Duration::from_secs(step_secs))
                .max(Duration::from_millis(50));
            soonest = Some(match soonest {
                Some(cur) => cur.min(wait),
                None => wait,
            });
        }
        self.next_link_tick = soonest.map(|d| now_mono + d);
    }

    fn recompute_link_tick(&mut self, now_mono: Instant) {
        self.recompute_link_tick_at(now_mono, chrono::Utc::now().timestamp());
    }

    /// Advances expired timers and upload progress independently of painting so a minimized
    /// window (0×0 on Windows, where `present()` skips `render_frame`) never spins on a past
    /// deadline. Returns `true` if visible state changed.
    fn tick_at(&mut self, now_mono: Instant, now_wall: i64) -> bool {
        let mut changed = false;
        if self
            .flashed
            .as_ref()
            .is_some_and(|(_, at)| now_mono.saturating_duration_since(*at) >= FLASH)
        {
            self.flashed = None;
            changed = true;
        }
        if self
            .delete_armed
            .is_some_and(|(_, at)| now_mono.saturating_duration_since(at) >= ARM)
        {
            self.delete_armed = None;
            changed = true;
        }
        if self.next_link_tick.is_some_and(|t| now_mono >= t) {
            self.recompute_link_tick_at(now_mono, now_wall);
            changed = true;
        }
        if self.busy {
            let progress = self.current_progress();
            if progress != self.last_painted_progress {
                self.last_painted_progress = progress;
                changed = true;
            }
        }
        changed
    }

    fn tick(&mut self, now_mono: Instant) -> bool {
        self.tick_at(now_mono, chrono::Utc::now().timestamp())
    }

    /// Pure timer check used by `about_to_wait` and tests: returns `true` only when a frame
    /// actually needs to be repainted, never spinning on an already-shown tooltip.
    fn redraw_due(&self, now: Instant) -> bool {
        if self
            .flashed
            .as_ref()
            .is_some_and(|(_, at)| now.saturating_duration_since(*at) >= FLASH)
        {
            return true;
        }
        if self
            .delete_armed
            .is_some_and(|(_, at)| now.saturating_duration_since(at) >= ARM)
        {
            return true;
        }
        if self.tooltip_key.is_some()
            && !self.tooltip_shown
            && now.saturating_duration_since(self.tooltip_since) >= TOOLTIP_DELAY
        {
            return true;
        }
        if self.busy && self.current_progress() != self.last_painted_progress {
            return true;
        }
        if self.next_link_tick.is_some_and(|t| now >= t) {
            return true;
        }
        false
    }

    fn render_frame(&mut self, canvas: &mut Canvas, atlas: &mut FontAtlas) {
        self.frame_nr += 1;
        let _ = self.events();
        if !self.closing
            && self.fatal.is_none()
            && !self.close_confirmation
            && !self.pending_drops.is_empty()
        {
            self.submit_pending_drops();
        }
        let _ = self.advance();

        let now_mono = Instant::now();
        let _ = self.tick(now_mono);
        self.last_painted_progress = self.current_progress();
        if self.next_link_tick.is_none() && !self.links.is_empty() {
            self.recompute_link_tick(now_mono);
        }

        let p = self.palette();
        let w = canvas.logical_width();
        let h = canvas.logical_height();
        canvas.clear(p.base);
        self.hits.clear();
        self.hits_view = self.current_hit_view();

        let held_review = self.hits_view == HitView::HeldReview;
        // Modal prompts keep hover and hit testing on their own controls.
        let bg_pointer = if self.close_confirmation || held_review || self.closing {
            None
        } else {
            self.pointer
        };

        // 1. Measure & paint footer at bottom first so central panel knows exact height.
        let footer_h = self.paint_footer(canvas, atlas, p, w, h, bg_pointer);

        // 2. Central panel (10px margin)
        let pad = 10.0;
        let content_x = pad;
        let content_w = (w - 2.0 * pad).max(40.0);
        let content_bottom = (h - footer_h - pad).max(pad + 20.0);
        let mut y = pad;

        if let Some(error) = self.fatal.clone() {
            let (lines, _) = atlas.wrap(&error, FONT, canvas.scale, content_w, 0);
            let lh = atlas.line_height(FONT, canvas.scale);
            for line in lines {
                canvas.draw_text(atlas, &line, content_x, y, FONT, p.red);
                y += lh;
            }
        } else {
            y = self.paint_header(
                canvas,
                atlas,
                p,
                Rect::new(content_x, y, content_w, 22.0),
                bg_pointer,
            );
            if self.settings {
                self.paint_settings(
                    canvas,
                    atlas,
                    p,
                    Rect::new(
                        content_x,
                        y + 4.0,
                        content_w,
                        (content_bottom - (y + 4.0)).max(0.0),
                    ),
                    bg_pointer,
                );
            } else {
                y = self.paint_drop_zone(
                    canvas,
                    atlas,
                    p,
                    Rect::new(content_x, y + 6.0, content_w, 68.0),
                    bg_pointer,
                );
                y = self.paint_durations(
                    canvas,
                    atlas,
                    p,
                    Rect::new(content_x, y + 8.0, content_w, 22.0),
                    bg_pointer,
                );
                self.paint_list(
                    canvas,
                    atlas,
                    p,
                    Rect::new(
                        content_x,
                        y + 8.0,
                        content_w,
                        (content_bottom - (y + 8.0)).max(0.0),
                    ),
                    bg_pointer,
                );
            }
        }

        // 3. Modal close confirmation (blocks all hits behind it)
        if self.close_confirmation {
            self.hits.clear();
            self.hits_view = HitView::Modal;
            self.paint_close_dialog(canvas, atlas, p, w, h);
        } else if held_review {
            self.hits.clear();
            self.paint_held_review(canvas, atlas, p, w, h);
        }

        // 4. Update hover tooltip tracking & draw tooltip on top
        self.last_hover_idx = self.hover_hit_index(self.pointer);
        self.update_and_paint_tooltip(canvas, atlas, p, w, h);
    }

    fn hover_hit_index(&self, pt: Option<Pos>) -> Option<usize> {
        let pt = pt?;
        self.hits.iter().rposition(|hit| hit.rect.contains(pt))
    }

    fn paint_header(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        row_rect: Rect,
        pointer: Option<Pos>,
    ) -> f32 {
        let (x, y, w, row_h) = (row_rect.x, row_rect.y, row_rect.w, row_rect.h);
        let mut cx = x;

        // Show "connecting…" while startup restore is running ahead of auto-connect so launches
        // do not flash a red "offline" header (O3-1).
        let connecting = self.connecting || (self.busy && (self.auto_connect || self.retry_saved));
        let (mark, ink, label) = match (&self.connected, connecting, self.recovering_key) {
            (Some(bucket), _, _) => (p.green, p.ok_text, format!("b2:{bucket}")),
            (None, _, true) => (p.blue, p.blue, "checking keychain…".to_owned()),
            (None, true, false) => (p.overlay, p.subtext, "connecting…".to_owned()),
            (None, false, false) => (p.red, p.red, "offline".to_owned()),
        };

        // The app name gives way first; the bucket name truncates before `pin`/`cfg`.
        if w > 300.0 {
            let adv = canvas.draw_text_vcenter(atlas, "tempshare", cx, row_rect, FONT, p.mauve);
            cx += adv + 8.0;
        }
        let sq = Rect::new(cx, row_rect.center_y() - 3.5, 7.0, 7.0);
        canvas.fill_rect(sq, mark);
        cx += 7.0 + 7.0;

        // Right-aligned `cfg` and `pin` buttons
        let btn_w = 34.0;
        let gap = 6.0;
        let cfg_rect = Rect::new(x + w - btn_w, y, btn_w, row_h);
        let pin_rect = Rect::new(cfg_rect.x - gap - btn_w, y, btn_w, row_h);

        let label_max_w = (pin_rect.x - 8.0 - cx).max(24.0);
        let (shown, _) = atlas.truncate(&label, FONT, canvas.scale, label_max_w);
        let shown_w = canvas.draw_text_vcenter(atlas, &shown, cx, row_rect, FONT, ink);
        let label_rect = Rect::new(cx, y, shown_w.min(label_max_w), row_h);
        self.hits.push(HitRegion {
            rect: label_rect,
            action: None,
            right_action: None,
            tooltip: Some(label),
            cursor: CursorIcon::Default,
        });

        if self.wayland_session {
            // Native Wayland (without XWayland) does not support keep-above; show dimmed truthfully.
            canvas.draw_text_centered(atlas, "pin", pin_rect, FONT, p.overlay.with_alpha(0.6));
            self.hits.push(HitRegion {
                rect: pin_rect,
                action: None,
                right_action: None,
                tooltip: Some("Keep on top is not supported on native Wayland sessions".to_owned()),
                cursor: CursorIcon::Default,
            });
        } else {
            self.paint_toggle_button(
                canvas,
                atlas,
                p,
                pin_rect,
                "pin",
                self.pinned,
                self.focus == Some(Focus::Pin),
                pointer,
                Action::TogglePin,
                if self.pinned {
                    "Stop keeping on top"
                } else {
                    "Keep on top of other windows"
                },
            );
        }
        self.paint_toggle_button(
            canvas,
            atlas,
            p,
            cfg_rect,
            "cfg",
            self.settings,
            self.focus == Some(Focus::Cfg),
            pointer,
            Action::ToggleCfg,
            "Connection settings",
        );

        y + row_h
    }

    #[allow(clippy::too_many_arguments)]
    fn paint_toggle_button(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        rect: Rect,
        label: &str,
        selected: bool,
        focused: bool,
        pointer: Option<Pos>,
        action: Action,
        tooltip: &str,
    ) {
        let hovered = pointer.is_some_and(|pt| rect.contains(pt));
        if selected {
            canvas.fill_rect(rect, p.peach);
            canvas.draw_text_centered(atlas, label, rect, FONT, p.on_accent);
        } else {
            if hovered {
                canvas.fill_rect(rect, p.surface);
                canvas.stroke_rect(rect, 1.0, p.overlay);
            }
            canvas.draw_text_centered(atlas, label, rect, FONT, p.text);
        }
        if focused {
            canvas.stroke_rect(rect.expand(1.0), 1.0, p.mauve);
        }
        self.hits.push(HitRegion {
            rect,
            action: Some(action),
            right_action: None,
            tooltip: Some(tooltip.to_owned()),
            cursor: CursorIcon::Pointer,
        });
    }

    fn paint_drop_zone(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        rect: Rect,
        pointer: Option<Pos>,
    ) -> f32 {
        let w = rect.w;
        let dragging = self.hovered_files > 0;
        let pending_sign_n = self.actionable_pending_sign_items().len();
        let connected = self.connected_bucket();
        let held_for_review = self
            .held
            .iter()
            .filter(|(_, origin)| connected.as_ref() != Some(origin))
            .count();
        let held_other = if connected.is_some() {
            held_for_review
        } else {
            0
        };
        let resume = self.waiting_action();
        let review = !self.busy && held_for_review > 0;
        let prompt_h = if resume || review {
            rect.h - 23.0
        } else {
            rect.h
        };
        let prompt = Rect::new(rect.x, rect.y, rect.w, prompt_h);
        let hovered = pointer.is_some_and(|pt| prompt.contains(pt));
        let waiting_n = self.waiting().saturating_sub(held_other);
        canvas.fill_rect(rect, p.mantle);
        if dragging {
            canvas.fill_rect(rect, p.peach.with_alpha(0.12));
        }
        if dragging || hovered {
            canvas.stroke_rect(rect, 1.0, p.peach);
        } else {
            canvas.dashed_rect(rect, 4.0, 3.0, p.overlay);
        }
        if self.focus == Some(Focus::DropZone) {
            canvas.stroke_rect(rect.expand(2.0), 1.0, p.mauve);
        }

        let checking = self.inbox.checking();
        let (title_text, detail) = if dragging {
            (
                "release to share".to_owned(),
                "upload starts right away".to_owned(),
            )
        } else if !self.busy
            && (checking > 0 || !self.pending_drops.is_empty())
            && !self.held.is_empty()
        {
            let new = self.queue.len() + self.pending_drops.len() + checking;
            let status = if new == checking {
                "checking"
            } else {
                "pending"
            };
            (
                format!("{new} {status}, {} held", self.held.len()),
                "stop keeps held files".to_owned(),
            )
        } else if checking > 0 && waiting_n == checking {
            (
                format!("checking {checking} file{}…", plural(checking)),
                "a moment; slow drives take longer".to_owned(),
            )
        } else if pending_sign_n > 0 && !self.busy {
            let title = if waiting_n > 0 {
                format!("{pending_sign_n} to link, {waiting_n} waiting")
            } else {
                format!(
                    "{pending_sign_n} uploaded, no link{}",
                    plural(pending_sign_n)
                )
            };
            (title, "click to browse for more files".to_owned())
        } else if waiting_n > 0 {
            let n = waiting_n;
            (
                format!("{n} file{} waiting", plural(n)),
                if connected.is_none() {
                    self.offline_waiting_detail(waiting_n)
                } else if self.paused {
                    "paused; browse for more files".into()
                } else if self.wayland_session {
                    "click to browse for more files".into()
                } else {
                    "next after this file; drop more".into()
                },
            )
        } else if self.busy && self.connected.is_some() {
            (
                "choose more files".to_owned(),
                if self.wayland_session {
                    "click to browse".to_owned()
                } else {
                    "drop files or click to browse".to_owned()
                },
            )
        } else if held_other > 0 {
            (
                format!("{held_other} file{} held", plural(held_other)),
                "click to browse for more files".to_owned(),
            )
        } else if self.wayland_session {
            (
                "choose files to share".to_owned(),
                format!(
                    "click to browse (link lasts {})",
                    short_duration(self.minutes)
                ),
            )
        } else {
            (
                "drop files to share".to_owned(),
                format!(
                    "or click to browse. link lasts {}",
                    short_duration(self.minutes)
                ),
            )
        };

        // Prompt-style title with a static block cursor.
        let full_title = format!("> {title_text}");
        let max_title_w = (w - 24.0).max(40.0);
        let (shown_title, _) = atlas.truncate(&full_title, TITLE_FONT, canvas.scale, max_title_w);
        let title_w = atlas.measure_text(&shown_title, TITLE_FONT, canvas.scale);
        let title_lh = atlas.line_height(TITLE_FONT, canvas.scale);
        let cursor_w = 7.0;
        let cursor_h = (title_lh - 4.0).max(10.0);
        let origin_x = rect.center_x() - (title_w + cursor_w + 2.0) * 0.5;
        let origin_y = prompt.center_y() - title_lh + 1.0;
        canvas.draw_text(atlas, &shown_title, origin_x, origin_y, TITLE_FONT, p.text);
        canvas.fill_rect(
            Rect::new(origin_x + title_w + 2.0, origin_y + 2.0, cursor_w, cursor_h),
            p.peach,
        );

        let (shown_detail, _) = atlas.truncate(&detail, SMALL, canvas.scale, (w - 16.0).max(40.0));
        let detail_w = atlas.measure_text(&shown_detail, SMALL, canvas.scale);
        let detail_lh = atlas.line_height(SMALL, canvas.scale);
        canvas.draw_text(
            atlas,
            &shown_detail,
            rect.center_x() - detail_w * 0.5,
            prompt.center_y() + 10.0 - detail_lh * 0.5,
            SMALL,
            p.subtext,
        );

        self.hits.push(HitRegion {
            rect,
            action: Some(Action::DropClick),
            right_action: None,
            tooltip: Some(if self.wayland_session {
                "Click to choose files (file drops require X11/XWayland)".to_owned()
            } else {
                "Click to choose files".to_owned()
            }),
            cursor: CursorIcon::Pointer,
        });

        let button_w = if resume && review {
            (rect.w - 18.0) * 0.5
        } else {
            rect.w - 12.0
        };
        let button_y = rect.bottom() - 23.0;
        if resume {
            let button = Rect::new(rect.x + 6.0, button_y, button_w, 19.0);
            canvas.stroke_rect(button, 1.0, p.overlay);
            self.paint_toggle_button(
                canvas,
                atlas,
                p,
                button,
                "resume waiting",
                false,
                self.focus == Some(Focus::ResumeWaiting),
                pointer,
                Action::ResumeWaiting,
                "Resume uploads and link creation for their original bucket",
            );
        }
        if review {
            let count = if connected.is_some() {
                held_for_review.min(MAX_QUEUE)
            } else {
                held_for_review
            };
            let label = format!("review {count} held");
            let button = Rect::new(rect.right() - button_w - 6.0, button_y, button_w, 19.0);
            canvas.stroke_rect(button, 1.0, p.overlay);
            self.paint_toggle_button(
                canvas,
                atlas,
                p,
                button,
                &label,
                false,
                self.focus == Some(Focus::ReviewHeld),
                pointer,
                Action::ReviewHeld(connected),
                "Review waiting files and their original buckets",
            );
        }
        rect.bottom()
    }

    fn paint_durations(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        row_rect: Rect,
        pointer: Option<Pos>,
    ) -> f32 {
        let (x, y, w, row_h) = (row_rect.x, row_rect.y, row_rect.w, row_rect.h);
        let label = "link expires in";
        let label_w = canvas.draw_text_vcenter(atlas, label, x, row_rect, FONT, p.subtext);
        self.hits.push(HitRegion {
            rect: Rect::new(x, y, label_w, row_h),
            action: None,
            right_action: None,
            tooltip: Some("Applies to new uploads and new links".to_owned()),
            cursor: CursorIcon::Default,
        });

        let chips_x = x + label_w + 8.0;
        let avail = (x + w - chips_x).max(90.0);
        let chip_w = (avail / 3.0).floor();
        for (index, unit) in UNITS.iter().enumerate() {
            let amount = self.amounts[index];
            let selected = self.unit == index;
            let cx = chips_x + index as f32 * chip_w;
            let cw = if index == 2 {
                (x + w - cx).max(chip_w)
            } else {
                chip_w
            };
            let rect = Rect::new(cx, y, cw, row_h);
            let hovered = pointer.is_some_and(|pt| rect.contains(pt));
            let text = format!("{amount}{}", unit.suffix);
            if selected {
                canvas.fill_rect(rect, p.peach);
                canvas.draw_text_centered(atlas, &text, rect, FONT, p.on_accent);
            } else {
                canvas.fill_rect(rect, if hovered { p.surface } else { p.mantle });
                canvas.stroke_rect(rect, 1.0, if hovered { p.overlay } else { p.surface });
                canvas.draw_text_centered(atlas, &text, rect, FONT, p.text);
            }
            if self.focus == Some(Focus::Unit(index)) {
                canvas.stroke_rect(rect.expand(1.0), 1.0, p.mauve);
            }
            let tip = if selected {
                format!(
                    "Click/Enter: +{step}{s}. Right-click/Shift+Enter: −{step}{s}. Range {}–{}{s}.",
                    unit.min,
                    unit.max,
                    step = unit.step,
                    s = unit.suffix,
                )
            } else {
                format!("Use {amount}{} links", unit.suffix)
            };
            self.hits.push(HitRegion {
                rect,
                action: Some(Action::UnitClick(index, true)),
                right_action: Some(Action::UnitClick(index, false)),
                tooltip: Some(tip),
                cursor: CursorIcon::Pointer,
            });
        }
        y + row_h
    }

    fn visible_item_indices(&self) -> (Vec<usize>, usize) {
        let mut indices = Vec::with_capacity(self.visible_count.min(self.items.len()));
        let mut total = 0usize;
        for (idx, item) in self.items.iter().enumerate().rev() {
            if item.state != State::Deleted {
                total += 1;
                if indices.len() < self.visible_count {
                    indices.push(idx);
                }
            }
        }
        (indices, total)
    }

    fn paint_list(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        area: Rect,
        pointer: Option<Pos>,
    ) {
        self.list_rect = area;
        if area.h <= 4.0 {
            self.list_max_scroll = 0.0;
            return;
        }
        let (indices, total) = self.visible_item_indices();
        if indices.is_empty() {
            self.list_max_scroll = 0.0;
            self.list_scroll = 0.0;
            let (lines, _) = atlas.wrap(
                "# no files yet. shared files appear here;\n# click one to copy its link.",
                SMALL,
                canvas.scale,
                area.w,
                0,
            );
            let lh = atlas.line_height(SMALL, canvas.scale);
            let mut ty = area.y + 6.0;
            for line in lines {
                canvas.draw_text(atlas, &line, area.x, ty, SMALL, p.subtext);
                ty += lh;
            }
            return;
        }
        let has_older = total > self.visible_count;
        let total_h = indices.len() as f32 * ROW_HEIGHT + if has_older { 32.0 } else { 0.0 };
        self.list_max_scroll = (total_h - area.h).max(0.0);
        self.list_scroll = self.list_scroll.clamp(0.0, self.list_max_scroll);

        let has_scrollbar = self.list_max_scroll > 0.5;
        let sb_w = if has_scrollbar { 8.0 } else { 0.0 };
        let row_w = (area.w - sb_w).max(40.0);
        let clip_rect = Rect::new(area.x, area.y, row_w, area.h);

        canvas.push_clip(clip_rect);
        let mut ry = area.y - self.list_scroll;
        for idx in indices {
            if ry + ROW_HEIGHT >= area.y && ry <= area.bottom() {
                let row_rect = Rect::new(area.x, ry, row_w, ROW_HEIGHT);
                let visible_pointer = pointer.filter(|pt| clip_rect.contains(*pt));
                self.paint_row(canvas, atlas, p, row_rect, clip_rect, idx, visible_pointer);
            }
            ry += ROW_HEIGHT;
        }
        if has_older {
            let btn_rect = Rect::new(area.x, ry + 6.0, 96.0, 22.0);
            if btn_rect.bottom() >= area.y && btn_rect.y <= area.bottom() {
                let hovered = pointer
                    .filter(|pt| clip_rect.contains(*pt))
                    .is_some_and(|pt| btn_rect.contains(pt));
                let focused = self.focus == Some(Focus::ShowOlder);
                canvas.fill_rect(btn_rect, if hovered { p.surface } else { p.mantle });
                canvas.stroke_rect(
                    btn_rect,
                    1.0,
                    if focused {
                        p.mauve
                    } else if hovered {
                        p.overlay
                    } else {
                        p.surface
                    },
                );
                canvas.draw_text_centered(atlas, "show older", btn_rect, FONT, p.text);
                self.hits.push(HitRegion {
                    rect: btn_rect.intersect(clip_rect),
                    action: Some(Action::ShowOlder),
                    right_action: None,
                    tooltip: None,
                    cursor: CursorIcon::Pointer,
                });
            }
        }
        canvas.pop_clip();

        if has_scrollbar {
            self.paint_scrollbar(
                canvas,
                p,
                Rect::new(area.right() - 5.0, area.y, 5.0, area.h),
                self.list_scroll,
                self.list_max_scroll,
                total_h,
                ScrollPane::History,
                pointer,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn paint_row(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        rect: Rect,
        clip: Rect,
        item_idx: usize,
        pointer: Option<Pos>,
    ) {
        let now = chrono::Utc::now().timestamp();
        let item_id = self.items[item_idx].id;
        let item_state = self.items[item_idx].state.clone();
        let item_source_changed = self.items[item_idx].source_changed;
        let item_size = self.items[item_idx].size;
        let item_duration = self.items[item_idx].duration_minutes;
        let item_expires = self.items[item_idx].expires_at;
        let item_has_version = self.items[item_idx].version_id.is_some();
        let item_has_error = self.items[item_idx].error.is_some();
        let item_recoverable = self.items[item_idx].has_recoverable_key();
        let item_retry = retry_allowed(&self.items[item_idx]);
        let item_blocked = blocked(&self.items[item_idx]);
        let trash_state = self.trash_state(&self.items[item_idx]);

        let hovered = pointer.is_some_and(|pt| rect.contains(pt));
        let focused = self.focus == Some(Focus::Row(item_id));
        let link = self
            .valid_link(item_id)
            .map(|l| (l.link.expires_at, l.persistent));
        let live = item_state == State::Ready && link.is_some();
        let awaiting_batch_sign = self.busy
            && self.copy_after
            && item_state == State::Uploaded
            && !item_has_error
            && !item_recoverable;
        let flashing = self
            .flashed
            .as_ref()
            .is_some_and(|(ids, at)| ids.contains(&item_id) && at.elapsed() < FLASH);
        let armed = self
            .delete_armed
            .is_some_and(|(id, at)| id == item_id && at.elapsed() < ARM);
        let can_act = !self.busy && self.connected.is_some();
        let manageable = item_has_version && !item_blocked;
        let local_only =
            !item_has_version && matches!(item_state, State::Queued | State::NeedsAttention);
        let session_only = link.is_some_and(|(_, persistent)| !persistent);
        let sent = self.current_progress();

        let (glyph, glyph_color) = match item_state {
            _ if item_source_changed => ("!", p.red),
            State::Ready if live && session_only => ("~", p.warn_text),
            State::Ready if live => ("+", p.green),
            State::Uploading | State::Signing | State::Queued => ("^", p.blue),
            State::Uploaded if awaiting_batch_sign => ("^", p.blue),
            State::Uploaded if item_recoverable => ("!", p.warn_text),
            State::Uncertain | State::NeedsAttention => ("!", p.red),
            State::Uploaded if item_has_error && item_retry => ("!", p.red),
            State::Deleting | State::DeleteFailed => ("x", p.red),
            _ => ("-", p.subtext),
        };
        let (status, status_color) = if flashing {
            ("copied".to_owned(), p.ok_text)
        } else {
            match item_state {
                _ if item_source_changed => ("changed".to_owned(), p.red),
                State::Uploading => (format!("{}%", percent(sent, item_size)), p.blue),
                State::Ready if live => (time_left(item_expires.unwrap_or(now) - now), p.subtext),
                State::Ready => ("expired".to_owned(), p.subtext),
                State::Uncertain | State::NeedsAttention => ("retry".to_owned(), p.red),
                State::DeleteFailed => ("delete failed".to_owned(), p.red),
                State::Uploaded if awaiting_batch_sign => ("uploaded".to_owned(), p.blue),
                State::Uploaded if item_recoverable => ("locked".to_owned(), p.warn_text),
                State::Uploaded if item_has_error && item_retry => ("retry".to_owned(), p.red),
                State::Uploaded => ("no link".to_owned(), p.subtext),
                _ => (item_state.label().to_lowercase(), p.subtext),
            }
        };

        if hovered || focused {
            canvas.fill_rect(rect, p.mantle);
        }
        if focused {
            canvas.stroke_rect(rect, 1.0, p.mauve);
        }

        // Layout right-to-left controls first so we know exact filename space & truncation.
        let compact = rect.w < 300.0;
        let gap = if compact { 3.0 } else { 4.0 };
        let mut right = rect.right() - 4.0;
        let btn_y = rect.center_y() - 10.0;
        let trash_w = if armed { 60.0 } else { 22.0 };
        right -= trash_w;
        let trash_rect = Rect::new(right, btn_y, trash_w, 20.0);

        right -= gap;
        let show_new =
            (hovered || focused) && manageable && !armed && item_state != State::DeleteFailed;
        let renew_rect = if show_new {
            let new_w = if compact { 28.0 } else { 34.0 };
            right -= new_w;
            let r = Rect::new(right, btn_y, new_w, 20.0);
            right -= gap;
            Some(r)
        } else {
            None
        };

        // Always keep row status visible (even at 280 px minimum width); filename truncates cleanly
        // with the full name on line 1 of the tooltip (S0-10).
        let show_status = !armed;
        let status_x = if show_status {
            let sw = atlas.measure_text(&status, SMALL, canvas.scale);
            right -= sw + 2.0;
            Some(right)
        } else {
            None
        };

        let text_rect = Rect::new(rect.x, rect.y, rect.w, rect.h - 2.0);
        canvas.draw_text_vcenter(atlas, glyph, rect.x + 6.0, text_rect, FONT, glyph_color);
        let name_left = rect.x + 22.0;
        let name_max_w = (right - name_left - 6.0).max(20.0);
        let name = &self.items[item_idx].name;
        let readable_name = escape_for_display(name, atlas);
        let (shown_name, name_truncated) =
            atlas.truncate(&readable_name, FONT, canvas.scale, name_max_w);
        canvas.draw_text_vcenter(atlas, &shown_name, name_left, text_rect, FONT, p.text);

        // Push row hit region BEFORE trash/`new` so buttons win hit-testing in reverse order.
        let mut tip = String::new();
        if name_truncated || readable_name.as_ref() != name.as_str() {
            tip.push_str(&readable_name);
            tip.push('\n');
        }
        if let (true, Some((expires_at, persistent))) = (live, link) {
            tip.push_str(&format!("Click to copy. Expires {}.", expiry(expires_at)));
            if !persistent {
                tip.push_str("\nThis link is kept for this session only.");
            }
        } else if awaiting_batch_sign {
            tip.push_str("Uploaded. Link will be created when the batch finishes.");
        } else if item_recoverable {
            tip.push_str(
                "Saved link could not be read while the keychain was locked. Click to recover it, or use new to replace it.",
            );
        } else if item_state == State::DeleteFailed {
            tip.push_str("The file may still exist. Click to delete it again.");
        } else if item_source_changed {
            tip.push_str("The file changed or moved after it was added. Click to remove it, then drop it again.");
        } else if item_retry {
            tip.push_str("Click to retry and copy the link.");
        } else if manageable {
            tip.push_str("Click to copy a new link.");
        }
        if let Some(error) = &self.items[item_idx].error {
            if !tip.is_empty() && !tip.ends_with('\n') {
                tip.push('\n');
            }
            tip.push_str(&escape_for_display(error, atlas));
        }
        let tip_opt = (!tip.trim().is_empty()).then(|| tip.trim().to_owned());
        self.hits.push(HitRegion {
            rect: rect.intersect(clip),
            action: Some(Action::RowClick(item_id)),
            right_action: None,
            tooltip: tip_opt,
            cursor: CursorIcon::Pointer,
        });

        // Paint status, `new`, and trash
        if let Some(sx) = status_x {
            canvas.draw_text_vcenter(atlas, &status, sx, text_rect, SMALL, status_color);
        }
        if let Some(r) = renew_rect {
            let renew_hovered = pointer.is_some_and(|pt| r.contains(pt));
            if renew_hovered {
                canvas.fill_rect(r, p.surface);
            }
            canvas.draw_text_centered(
                atlas,
                "new",
                r,
                FONT,
                if can_act { p.blue } else { p.overlay },
            );
            self.hits.push(HitRegion {
                rect: r.intersect(clip),
                action: Some(Action::RowNew(item_id)),
                right_action: None,
                tooltip: Some(format!(
                    "Copy a new {} link (or press N). Older links keep working until they expire.",
                    duration_label(self.minutes)
                )),
                cursor: CursorIcon::Pointer,
            });
        }

        let trash_hovered = pointer.is_some_and(|pt| trash_rect.contains(pt));
        if armed {
            canvas.fill_rect(trash_rect, p.red);
            canvas.draw_text_centered(
                atlas,
                if local_only { "remove?" } else { "delete?" },
                trash_rect,
                FONT,
                p.base,
            );
        } else {
            let ink = match (trash_state, trash_hovered, hovered) {
                (Err(_), _, _) => p.overlay.with_alpha(0.6),
                (Ok(_), true, _) => p.red,
                (Ok(_), false, true) => p.text,
                (Ok(_), false, false) => p.subtext,
            };
            canvas.trash_icon(trash_rect.center_x(), trash_rect.center_y(), ink);
        }
        let trash_tip = match (trash_state, armed, local_only) {
            (Err(reason), _, _) => reason,
            (Ok(_), true, false) => "Click again (or press Delete) to delete the file from B2",
            (Ok(_), true, true) => "Click again (or press Delete) to remove it from the list",
            (Ok(_), false, false) => "Delete the file from B2 (or press Delete)",
            (Ok(_), false, true) => "Remove from the list (it never reached B2)",
        };
        self.hits.push(HitRegion {
            rect: trash_rect.intersect(clip),
            action: Some(if armed {
                Action::RowConfirmDelete(item_id)
            } else {
                Action::RowArmDelete(item_id)
            }),
            right_action: None,
            tooltip: Some(trash_tip.to_owned()),
            cursor: CursorIcon::Pointer,
        });

        // Divider + fuse (remaining link lifetime or upload progress)
        canvas.hline(rect.x, rect.right(), rect.bottom() - 1.0, 1.0, p.surface);
        let (fraction, color) = match item_state {
            State::Uploading => (percent(sent, item_size) as f32 / 100.0, p.blue),
            State::Ready if live => {
                let total = (item_duration.max(1) as f32) * 60.0;
                let left = item_expires.map_or(0, |t| t - now) as f32;
                ((left / total).clamp(0.02, 1.0), p.peach)
            }
            _ => (0.0, p.peach),
        };
        if fraction > 0.0 {
            let track_w = (rect.right() - 6.0 - name_left).max(0.0);
            canvas.fill_rect(
                Rect::new(name_left, rect.bottom() - 3.0, track_w * fraction, 2.0),
                color,
            );
        }
    }

    fn paint_settings(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        area: Rect,
        pointer: Option<Pos>,
    ) {
        self.settings_focus_y.clear();
        if area.h <= 4.0 {
            self.settings_rect = area;
            self.settings_max_scroll = 0.0;
            return;
        }
        let lh_small = atlas.line_height(SMALL, canvas.scale);
        let pending_sign_n = self.actionable_pending_sign_items().len();
        let queued = self.queue.len() + self.held.len();
        let has_queue = queued > 0 || pending_sign_n > 0;
        // Exact layout height computed from the same step sizes used below.
        let content_h = (if has_queue { 28.0 } else { 0.0 })
            + 4.0
            + 3.0 * (lh_small + 3.0 + 24.0 + 8.0)
            + 26.0
            + 3.0 * lh_small
            + 4.0;
        // Pin `connect` / `use saved key` at the bottom only when the form overflows (e.g.
        // 280x300); at default 340x480 keep them compactly right below the form (O0-7, O1-4).
        let actions_h = 30.0;
        let pinned_actions = content_h + actions_h > area.h;
        let scroll_h = if pinned_actions {
            (area.h - actions_h).max(20.0)
        } else {
            area.h
        };
        let scroll_area = Rect::new(area.x, area.y, area.w, scroll_h);
        self.settings_rect = scroll_area;
        self.settings_content_h = content_h;
        self.settings_max_scroll = (content_h - scroll_area.h).max(0.0);
        self.settings_scroll = self.settings_scroll.clamp(0.0, self.settings_max_scroll);

        let has_sb = self.settings_max_scroll > 0.5;
        let w = (scroll_area.w - if has_sb { 10.0 } else { 0.0 }).max(40.0);
        let clip = Rect::new(scroll_area.x, scroll_area.y, w, scroll_area.h);
        let vis_ptr = pointer.filter(|pt| clip.contains(*pt));

        canvas.push_clip(clip);
        let mut rel_y = 0.0;
        let x = scroll_area.x;
        let narrow = w < 260.0;
        let row_font = if narrow { SMALL } else { FONT };

        if has_queue {
            let y = scroll_area.y + rel_y - self.settings_scroll;
            self.settings_focus_y
                .insert(Focus::ClearQueue, (rel_y, rel_y + 20.0));
            let clear_w = 48.0;
            let clear_rect = Rect::new(x + w - clear_w, y, clear_w, 20.0);
            let (label, clear_tip) = match (queued, pending_sign_n) {
                (q, p) if q > 0 && p > 0 => (
                    format!("# {q} waiting, {p} to link"),
                    "Forget the waiting files and dismiss the batch-link prompt (uploaded files stay in history)",
                ),
                (q, _) if q > 0 => (
                    format!("# {q} file{} waiting to upload", plural(q)),
                    "Forget the waiting files",
                ),
                (_, p) => (
                    format!("# {p} uploaded file{} awaiting link", plural(p)),
                    "Dismiss the batch-link prompt (uploaded files stay in history)",
                ),
            };
            let (shown, _) = atlas.truncate(
                &label,
                row_font,
                canvas.scale,
                (clear_rect.x - x - 6.0).max(20.0),
            );
            canvas.draw_text_vcenter(
                atlas,
                &shown,
                x,
                Rect::new(x, y, clear_rect.x - x, 20.0),
                row_font,
                p.warn_text,
            );
            let chov = vis_ptr.is_some_and(|pt| clear_rect.contains(pt));
            let cfoc = self.focus == Some(Focus::ClearQueue);
            canvas.fill_rect(clear_rect, if chov { p.surface } else { p.mantle });
            canvas.stroke_rect(
                clear_rect,
                1.0,
                if cfoc {
                    p.mauve
                } else if chov {
                    p.overlay
                } else {
                    p.surface
                },
            );
            canvas.draw_text_centered(atlas, "clear", clear_rect, SMALL, p.text);
            self.hits.push(HitRegion {
                rect: clear_rect.intersect(clip),
                action: Some(Action::ClearQueue),
                right_action: None,
                tooltip: Some(clear_tip.to_owned()),
                cursor: CursorIcon::Pointer,
            });
            rel_y += 28.0;
        }

        rel_y += 4.0;
        let enabled = !self.busy;
        let labels = [
            ("--bucket", self.bucket.clone(), false),
            ("--key-id", self.key_id.clone(), false),
            ("--key", self.key.clone(), true),
        ];
        for (idx, (label, value, secret)) in labels.into_iter().enumerate() {
            let start_rel = rel_y;
            let y_lbl = scroll_area.y + rel_y - self.settings_scroll;
            canvas.draw_text(atlas, label, x, y_lbl, SMALL, p.subtext);
            rel_y += lh_small + 3.0;
            let y = scroll_area.y + rel_y - self.settings_scroll;
            let rect = Rect::new(x, y, w, 24.0);
            self.settings_focus_y
                .insert(Focus::Field(idx), (start_rel, rel_y + 24.0));
            let focused = enabled && self.focus == Some(Focus::Field(idx));
            let hovered = enabled && vis_ptr.is_some_and(|pt| rect.contains(pt));
            canvas.fill_rect(rect, p.mantle);
            canvas.stroke_rect(
                rect,
                1.0,
                if focused {
                    p.peach
                } else if hovered {
                    p.overlay
                } else {
                    p.surface
                },
            );

            let display: String = if secret {
                "•".repeat(value.chars().count())
            } else {
                value
            };
            let inner_pad = 6.0;
            let inner_w = (rect.w - 2.0 * inner_pad).max(10.0);
            let inner_clip = Rect::new(rect.x + inner_pad, rect.y + 1.0, inner_w, rect.h - 2.0);
            let mut edit = self.fields[idx];
            edit.clamp(&display);
            edit.text_x = inner_clip.x;
            let caret_x = atlas.measure_text(
                &display[..byte_index(&display, edit.cursor)],
                FONT,
                canvas.scale,
            );
            if caret_x - edit.scroll_x > inner_w - 2.0 {
                edit.scroll_x = caret_x - inner_w + 4.0;
            } else if caret_x < edit.scroll_x {
                edit.scroll_x = caret_x;
            }
            edit.scroll_x = edit.scroll_x.max(0.0);
            self.fields[idx] = edit;

            canvas.push_clip(inner_clip);
            let tx = inner_clip.x - edit.scroll_x;
            if focused && edit.has_selection() {
                let (a, b) = edit.selection();
                let sx0 = tx
                    + atlas.measure_text(&display[..byte_index(&display, a)], FONT, canvas.scale);
                let sx1 = tx
                    + atlas.measure_text(&display[..byte_index(&display, b)], FONT, canvas.scale);
                canvas.fill_rect(
                    Rect::new(sx0, rect.y + 3.0, (sx1 - sx0).max(2.0), rect.h - 6.0),
                    p.peach.with_alpha(0.35),
                );
            }
            canvas.draw_text_vcenter(
                atlas,
                &display,
                tx,
                rect,
                FONT,
                if enabled { p.text } else { p.overlay },
            );
            if focused {
                canvas.fill_rect(
                    Rect::new(tx + caret_x, rect.y + 4.0, 1.5, rect.h - 8.0),
                    p.peach,
                );
            }
            canvas.pop_clip();

            if enabled {
                self.hits.push(HitRegion {
                    rect: rect.intersect(clip),
                    action: Some(Action::FocusField(idx, inner_clip.x)),
                    right_action: None,
                    tooltip: None,
                    cursor: CursorIcon::Text,
                });
            }
            rel_y += 24.0 + 8.0;
        }

        // Checkbox: remember key in system keychain
        let y_cb = scroll_area.y + rel_y - self.settings_scroll;
        self.settings_focus_y
            .insert(Focus::Remember, (rel_y, rel_y + 20.0));
        let cb_row = Rect::new(x, y_cb, w, 20.0);
        let box_rect = Rect::new(x, y_cb + 2.0, 16.0, 16.0);
        let cb_hov = enabled && vis_ptr.is_some_and(|pt| cb_row.contains(pt));
        canvas.fill_rect(box_rect, if cb_hov { p.surface } else { p.mantle });
        canvas.stroke_rect(
            box_rect,
            1.0,
            if self.focus == Some(Focus::Remember) {
                p.mauve
            } else if cb_hov {
                p.overlay
            } else {
                p.surface
            },
        );
        if self.remember {
            canvas.checkmark(box_rect, if enabled { p.text } else { p.overlay });
        }
        let (cb_lbl, _) = atlas.truncate(
            "remember key in system keychain",
            row_font,
            canvas.scale,
            (w - 24.0).max(20.0),
        );
        canvas.draw_text_vcenter(
            atlas,
            &cb_lbl,
            x + 22.0,
            cb_row,
            row_font,
            if enabled { p.text } else { p.overlay },
        );
        if enabled {
            self.hits.push(HitRegion {
                rect: cb_row.intersect(clip),
                action: Some(Action::ToggleRemember),
                right_action: None,
                tooltip: None,
                cursor: CursorIcon::Pointer,
            });
        }
        rel_y += 26.0;

        let comment = "# key limited to one private bucket\n# needs: listBuckets listFiles\n#   writeFiles shareFiles deleteFiles";
        for line in comment.lines() {
            let y_c = scroll_area.y + rel_y - self.settings_scroll;
            let (shown, _) = atlas.truncate(line, SMALL, canvas.scale, w);
            canvas.draw_text(atlas, &shown, x, y_c, SMALL, p.subtext);
            rel_y += lh_small;
        }
        canvas.pop_clip();

        if has_sb {
            self.paint_scrollbar(
                canvas,
                p,
                Rect::new(scroll_area.right() - 5.0, scroll_area.y, 5.0, scroll_area.h),
                self.settings_scroll,
                self.settings_max_scroll,
                content_h,
                ScrollPane::Settings,
                pointer,
            );
        }

        // Action bar (`connect` and `use saved key`): directly under the form when it fits,
        // pinned to the bottom when the form scrolls (O0-7, O1-4).
        let btn_y = if pinned_actions {
            scroll_area.bottom() + 6.0
        } else {
            (scroll_area.y + content_h + 6.0).min(area.bottom() - 24.0)
        };
        let ready = self.connect_ready();
        let conn_rect = Rect::new(x, btn_y, 74.0, 24.0);
        let conn_hov = ready && pointer.is_some_and(|pt| conn_rect.contains(pt));
        canvas.fill_rect(conn_rect, if conn_hov { p.surface } else { p.mantle });
        canvas.stroke_rect(
            conn_rect,
            1.0,
            if self.focus == Some(Focus::Connect) {
                p.mauve
            } else if conn_hov {
                p.overlay
            } else {
                p.surface
            },
        );
        canvas.draw_text_centered(
            atlas,
            "connect",
            conn_rect,
            FONT,
            if ready { p.text } else { p.overlay },
        );
        if ready {
            self.hits.push(HitRegion {
                rect: conn_rect,
                action: Some(Action::Connect),
                right_action: None,
                tooltip: None,
                cursor: CursorIcon::Pointer,
            });
        }

        let saved_enabled = self.use_saved_enabled();
        let saved_rect = Rect::new(conn_rect.right() + 8.0, btn_y, 118.0, 24.0);
        let saved_hov = saved_enabled && pointer.is_some_and(|pt| saved_rect.contains(pt));
        canvas.fill_rect(saved_rect, if saved_hov { p.surface } else { p.mantle });
        canvas.stroke_rect(
            saved_rect,
            1.0,
            if self.focus == Some(Focus::UseSaved) {
                p.mauve
            } else if saved_hov {
                p.overlay
            } else {
                p.surface
            },
        );
        canvas.draw_text_centered(
            atlas,
            "use saved key",
            saved_rect,
            FONT,
            if saved_enabled { p.text } else { p.overlay },
        );
        self.hits.push(HitRegion {
            rect: saved_rect,
            action: saved_enabled.then_some(Action::UseSaved),
            right_action: None,
            tooltip: (!self.saved_key_available)
                .then(|| "No key saved in the OS credential store.".to_owned()),
            cursor: if saved_enabled {
                CursorIcon::Pointer
            } else {
                CursorIcon::Default
            },
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn paint_scrollbar(
        &mut self,
        canvas: &mut Canvas,
        p: Palette,
        track: Rect,
        scroll: f32,
        max_scroll: f32,
        content_h: f32,
        pane: ScrollPane,
        pointer: Option<Pos>,
    ) {
        canvas.fill_rect(track, p.mantle);
        let frac = (track.h / content_h).clamp(0.12, 1.0);
        let thumb_h = (track.h * frac).max(20.0).min(track.h);
        let travel = (track.h - thumb_h).max(1.0);
        let thumb_y = track.y + (scroll / max_scroll.max(1.0)) * travel;
        let thumb = Rect::new(track.x, thumb_y, track.w, thumb_h);
        let hit = Rect::new(track.x - 3.0, track.y, track.w + 3.0, track.h);
        let hovered = pointer.is_some_and(|pt| hit.contains(pt));
        // Visible thumb contrast in both Mocha and Latte (O0-7, N1-5).
        canvas.fill_rect(thumb, if hovered { p.subtext } else { p.overlay });
        self.hits.push(HitRegion {
            rect: hit,
            action: Some(Action::Scrollbar {
                thumb_y,
                thumb_h,
                drag: ScrollDrag {
                    pane,
                    grab_offset: thumb_h * 0.5,
                    track_y: track.y,
                    travel,
                    max_scroll,
                },
            }),
            right_action: None,
            tooltip: None,
            cursor: CursorIcon::Default,
        });
    }

    fn paint_footer(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        w: f32,
        h: f32,
        pointer: Option<Pos>,
    ) -> f32 {
        let pad_x = 10.0;
        let pad_y = 6.0;
        let inner_w = (w - 2.0 * pad_x).max(40.0);
        let lh = atlas.line_height(SMALL, canvas.scale);
        let show_stop = self.can_stop();
        let parts = self.footer_parts();
        let color = match parts.tone {
            Tone::Alert => p.red,
            Tone::Info => p.subtext,
        };

        let note_lines: Vec<String> = parts
            .note
            .as_ref()
            .map(|n| {
                atlas
                    .wrap(&format!("! {n}"), SMALL, canvas.scale, inner_w, 2)
                    .0
            })
            .unwrap_or_default();

        let msg_w = (inner_w - if show_stop { 52.0 } else { 0.0 }).max(40.0);
        let readable_line = escape_for_display(&parts.line, atlas);
        let (msg_lines, elided) = if !parts.line.is_empty() || !parts.copied.is_empty() {
            let mut combined = String::from("› ");
            if !parts.copied.is_empty() {
                combined.push_str(&parts.copied);
                if !parts.line.is_empty() {
                    combined.push(' ');
                }
            }
            combined.push_str(&readable_line);
            atlas.wrap(&combined, SMALL, canvas.scale, msg_w, 2)
        } else {
            (Vec::new(), false)
        };

        let note_h = if note_lines.is_empty() {
            0.0
        } else {
            note_lines.len() as f32 * lh + 3.0
        };
        let body_h = (msg_lines.len().max(1) as f32 * lh).max(if show_stop { 20.0 } else { lh });
        let footer_h = pad_y * 2.0 + note_h + body_h;
        let top = (h - footer_h).max(0.0);

        canvas.fill_rect(Rect::new(0.0, top, w, footer_h), p.mantle);
        let mut y = top + pad_y;

        if let Some(note) = &parts.note {
            let note_start = y;
            for line in &note_lines {
                canvas.draw_text(atlas, line, pad_x, y, SMALL, p.warn_text);
                y += lh;
            }
            self.hits.push(HitRegion {
                rect: Rect::new(pad_x, note_start, inner_w, note_lines.len() as f32 * lh),
                action: None,
                right_action: None,
                tooltip: Some(format!(
                    "{note} History holds about 12,000 files; past that, TempShare can no longer save its history."
                )),
                cursor: CursorIcon::Default,
            });
            y += 3.0;
        }

        let msg_start = y;
        let mut remaining_ok = parts.copied.chars().count();
        for (line_idx, line) in msg_lines.iter().enumerate() {
            let mut cx = pad_x;
            let mut rest = line.as_str();
            if line_idx == 0
                && let Some(after) = rest.strip_prefix("› ")
            {
                cx += canvas.draw_text(atlas, "› ", cx, y, SMALL, p.subtext);
                rest = after;
            }
            if remaining_ok > 0 && !rest.is_empty() {
                let take_chars = remaining_ok.min(rest.chars().count());
                let split = byte_index(rest, take_chars);
                let (ok_part, tail) = rest.split_at(split);
                cx += canvas.draw_text(atlas, ok_part, cx, y, SMALL, p.ok_text);
                remaining_ok =
                    remaining_ok.saturating_sub(take_chars + usize::from(tail.is_empty()));
                rest = tail;
            }
            if !rest.is_empty() {
                canvas.draw_text(atlas, rest, cx, y, SMALL, color);
            }
            y += lh;
        }
        if elided {
            let full = format!("{} {readable_line}", parts.copied);
            self.hits.push(HitRegion {
                rect: Rect::new(pad_x, msg_start, msg_w, msg_lines.len() as f32 * lh),
                action: None,
                right_action: None,
                tooltip: Some(full.trim().to_owned()),
                cursor: CursorIcon::Default,
            });
        }

        if show_stop {
            let stop_rect = Rect::new(
                w - pad_x - 42.0,
                msg_start + (body_h - 20.0) * 0.5,
                42.0,
                20.0,
            );
            let hovered = pointer.is_some_and(|pt| stop_rect.contains(pt));
            let focused = self.focus == Some(Focus::Stop);
            canvas.fill_rect(stop_rect, if hovered { p.surface } else { p.base });
            canvas.stroke_rect(
                stop_rect,
                1.0,
                if focused {
                    p.mauve
                } else if hovered {
                    p.overlay
                } else {
                    p.surface
                },
            );
            canvas.draw_text_centered(atlas, "stop", stop_rect, SMALL, p.red);
            self.hits.push(HitRegion {
                rect: stop_rect,
                action: Some(Action::Stop),
                right_action: None,
                tooltip: Some(if self.can_stop_worker() {
                    if self.held.is_empty() {
                        "Stop the current operation and discard waiting files".to_owned()
                    } else {
                        format!("Stop the current operation and discard all waiting files, including {} held.", self.held.len())
                    }
                } else {
                    let pending = self.pending_intake();
                    if self.held.is_empty() {
                        format!("Discard {pending} queued or checking.")
                    } else {
                        format!("Discard {pending} queued or checking. Keep {} held.", self.held.len())
                    }
                }),
                cursor: CursorIcon::Pointer,
            });
        }

        footer_h
    }

    fn paint_close_dialog(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        w: f32,
        h: f32,
    ) {
        self.shade_background(canvas, w, h);

        let waiting = self.waiting();
        let dlg_w = (w - 28.0).clamp(220.0, 300.0);
        let pad = 10.0;
        let inner_w = dlg_w - 2.0 * pad;
        let lh = atlas.line_height(FONT, canvas.scale);

        let mut body_lines = Vec::new();
        if self.busy {
            body_lines.extend(
                atlas
                    .wrap(
                        "The current operation stops. Interrupted work is checked again when you retry; uploaded files are kept.",
                        FONT,
                        canvas.scale,
                        inner_w,
                        0,
                    )
                    .0,
            );
        }
        if waiting > 0 {
            if !body_lines.is_empty() {
                body_lines.push(String::new());
            }
            body_lines.extend(
                atlas
                    .wrap(
                        &format!(
                            "{waiting} waiting file{} will not be uploaded.",
                            plural(waiting)
                        ),
                        FONT,
                        canvas.scale,
                        inner_w,
                        0,
                    )
                    .0,
            );
        }

        let title_h = 28.0;
        let body_h = body_lines.len() as f32 * lh;
        let dlg_h = title_h + pad + body_h + 10.0 + 24.0 + pad;
        let dlg = Rect::new((w - dlg_w) * 0.5, (h - dlg_h) * 0.5, dlg_w, dlg_h);

        canvas.fill_rect(dlg, p.mantle);
        canvas.stroke_rect(dlg, 1.0, p.overlay);
        let title_rect = Rect::new(dlg.x + 1.0, dlg.y + 1.0, dlg.w - 2.0, title_h - 1.0);
        canvas.fill_rect(title_rect, p.surface);
        canvas.draw_text_centered(atlas, "close tempshare?", title_rect, TITLE_FONT, p.text);

        let mut y = dlg.y + title_h + pad;
        for line in &body_lines {
            if !line.is_empty() {
                canvas.draw_text(atlas, line, dlg.x + pad, y, FONT, p.text);
            }
            y += lh;
        }

        let btn_y = dlg.bottom() - pad - 24.0;
        let close_rect = Rect::new(dlg.x + pad, btn_y, 60.0, 24.0);
        let keep_rect = Rect::new(close_rect.right() + 8.0, btn_y, 88.0, 24.0);

        for (rect, label, focus_id, action) in [
            (
                close_rect,
                "close",
                Focus::CloseConfirm,
                Action::CloseConfirm,
            ),
            (keep_rect, "keep open", Focus::CloseKeep, Action::CloseKeep),
        ] {
            let hovered = self.pointer.is_some_and(|pt| rect.contains(pt));
            let focused = self.focus == Some(focus_id);
            canvas.fill_rect(rect, if hovered { p.surface } else { p.base });
            canvas.stroke_rect(
                rect,
                1.0,
                if focused {
                    p.mauve
                } else if hovered {
                    p.overlay
                } else {
                    p.surface
                },
            );
            canvas.draw_text_centered(atlas, label, rect, FONT, p.text);
            self.hits.push(HitRegion {
                rect,
                action: Some(action),
                right_action: None,
                tooltip: None,
                cursor: CursorIcon::Pointer,
            });
        }
    }

    fn shade_background(&self, canvas: &mut Canvas, w: f32, h: f32) {
        let shade = if self.dark_mode {
            Color::rgba(0x0B, 0x0B, 0x12, 165)
        } else {
            Color::rgba(0x1E, 0x1E, 0x2E, 110)
        };
        canvas.fill_rect(Rect::new(0.0, 0.0, w, h), shade);
    }

    fn paint_held_review(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        w: f32,
        h: f32,
    ) {
        self.shade_background(canvas, w, h);
        let Some(review) = &mut self.held_review else {
            return;
        };
        let width = (w - 28.0).clamp(220.0, 420.0);
        let height = (h - 48.0).clamp(220.0, 400.0);
        let panel = Rect::new((w - width) * 0.5, (h - height) * 0.5, width, height);
        canvas.fill_rect(panel, p.mantle);
        canvas.stroke_rect(panel, 1.0, p.overlay);
        let x = panel.x + 10.0;
        let width = panel.w - 20.0;
        let line_h = atlas.line_height(FONT, canvas.scale);
        let can_send = review.target.is_some();
        let (heading, _) = atlas.wrap(&review.heading, FONT, canvas.scale, width, 0);
        let mut y = panel.y + 10.0;
        for line in heading {
            canvas.draw_text(atlas, &line, x, y, FONT, p.text);
            y += line_h;
        }
        let button_y = panel.bottom() - 34.0;
        let clip = Rect::new(x, y + 6.0, width, (button_y - y - 14.0).max(0.0));
        let scale = canvas.scale;
        if review
            .layout
            .as_ref()
            .is_none_or(|layout| layout.width != width || layout.scale != scale)
        {
            let mut lines = Vec::new();
            for (path, bucket) in &review.files {
                let origin = format!("from {}", bucket.1);
                let wrap_width = width - 7.0;
                let (origins, _) = atlas.wrap(&origin, FONT, scale, wrap_width, 0);
                lines.extend(origins.into_iter().map(|line| (line, true)));
                lines.extend(
                    wrap_review_path(path, atlas, scale, wrap_width)
                        .into_iter()
                        .map(|line| (line, false)),
                );
                lines.push((String::new(), false));
            }
            lines.pop();
            review.layout = Some(HeldReviewLayout {
                width,
                scale,
                lines,
            });
        }
        let lines = &review.layout.as_ref().unwrap().lines;
        let full_h = lines.len() as f32 * line_h;
        review.max_scroll = (full_h - clip.h).max(0.0);
        review.scroll = review.scroll.min(review.max_scroll);
        canvas.push_clip(clip);
        let first = (review.scroll / line_h).floor() as usize;
        let visible = (clip.h / line_h).ceil() as usize + 1;
        for (index, (line, is_origin)) in lines.iter().enumerate().skip(first).take(visible) {
            let y = clip.y + index as f32 * line_h - review.scroll;
            canvas.draw_text(
                atlas,
                line,
                x,
                y,
                FONT,
                if *is_origin { p.subtext } else { p.text },
            );
        }
        let scroll = review.scroll;
        let max_scroll = review.max_scroll;
        canvas.pop_clip();
        if max_scroll > 0.0 {
            self.paint_scrollbar(
                canvas,
                p,
                Rect::new(clip.right() - 4.0, clip.y, 4.0, clip.h),
                scroll,
                max_scroll,
                full_h,
                ScrollPane::HeldReview,
                self.pointer,
            );
        }

        let buttons = [
            (
                0.0,
                if can_send { "keep waiting" } else { "back" },
                Focus::KeepHeld,
                Action::KeepHeld,
                "Keep files for their original buckets",
            ),
            (
                width * 0.5 + 3.0,
                if can_send { "send files" } else { "settings" },
                Focus::HeldPrimary,
                Action::HeldPrimary,
                if can_send {
                    "Upload these files to the displayed bucket"
                } else {
                    "Open connection settings"
                },
            ),
        ];
        let button_w = width * 0.5 - 3.0;
        for (offset, label, focus, action, tip) in buttons {
            let button = Rect::new(x + offset, button_y, button_w, 24.0);
            canvas.stroke_rect(button, 1.0, p.overlay);
            self.paint_toggle_button(
                canvas,
                atlas,
                p,
                button,
                label,
                false,
                self.focus == Some(focus),
                self.pointer,
                action,
                tip,
            );
        }
    }

    fn update_and_paint_tooltip(
        &mut self,
        canvas: &mut Canvas,
        atlas: &mut FontAtlas,
        p: Palette,
        w: f32,
        h: f32,
    ) {
        let active_tip = if self.mouse_down || self.hovered_files > 0 {
            None
        } else {
            self.last_hover_idx
                .and_then(|idx| self.hits.get(idx))
                .and_then(|hit| hit.tooltip.clone())
        };
        if active_tip != self.tooltip_key {
            self.tooltip_key = active_tip;
            self.tooltip_since = Instant::now();
            self.tooltip_shown = false;
            self.tooltip_first_line = 0;
            self.tooltip_last_start = 0;
            return;
        }
        let (Some(tip), Some(pt)) = (&self.tooltip_key, self.pointer) else {
            self.tooltip_shown = false;
            return;
        };
        if self.tooltip_since.elapsed() < TOOLTIP_DELAY {
            self.tooltip_shown = false;
            return;
        }
        self.tooltip_shown = true;
        let max_w = (w - 24.0).clamp(120.0, 280.0);
        let (lines, _) = atlas.wrap(tip, SMALL, canvas.scale, max_w, 0);
        if lines.is_empty() {
            return;
        }
        let lh = atlas.line_height(SMALL, canvas.scale);
        let pad = 6.0;
        let rows_that_fit = ((h - 8.0 - 2.0 * pad) / lh).floor() as usize;
        if rows_that_fit < 2 {
            return;
        }
        let overflow = lines.len() > rows_that_fit;
        let visible = if overflow {
            rows_that_fit - 1
        } else {
            lines.len()
        };
        self.tooltip_last_start = lines.len() - visible;
        self.tooltip_first_line = self.tooltip_first_line.min(self.tooltip_last_start);
        let shown = &lines[self.tooltip_first_line..self.tooltip_first_line + visible];
        let text_w = if overflow {
            max_w
        } else {
            shown
                .iter()
                .map(|l| atlas.measure_text(l, SMALL, canvas.scale))
                .fold(0.0_f32, f32::max)
        };
        let box_w = (text_w + 2.0 * pad).min(w - 8.0);
        let box_h = (visible + usize::from(overflow)) as f32 * lh + 2.0 * pad;
        let mut tx = pt.x + 10.0;
        let mut ty = pt.y + 16.0;
        if tx + box_w > w - 4.0 {
            tx = (w - 4.0 - box_w).max(4.0);
        }
        if ty + box_h > h - 4.0 {
            ty = (pt.y - box_h - 6.0).max(4.0);
        }
        let rect = Rect::new(tx, ty, box_w, box_h);
        canvas.fill_rect(rect, p.mantle);
        canvas.stroke_rect(rect, 1.0, p.overlay);
        let mut ly = rect.y + pad;
        for line in shown {
            canvas.draw_text(atlas, line, rect.x + pad, ly, SMALL, p.text);
            ly += lh;
        }
        if overflow {
            let range = format!(
                "scroll  {}–{} of {}",
                self.tooltip_first_line + 1,
                self.tooltip_first_line + visible,
                lines.len()
            );
            canvas.draw_text(atlas, &range, rect.x + pad, ly, SMALL, p.subtext);
        }
    }

    fn current_cursor(&self) -> CursorIcon {
        self.last_hover_idx
            .and_then(|idx| self.hits.get(idx))
            .map_or(CursorIcon::Default, |hit| hit.cursor)
    }

    fn handle_click(
        &mut self,
        pt: Pos,
        button: MouseButton,
        atlas: &mut FontAtlas,
        scale: f32,
    ) -> bool {
        if self.closing || self.hits.is_empty() || self.hits_view != self.current_hit_view() {
            return false;
        }
        let hit = self
            .hits
            .iter()
            .rev()
            .find(|h| h.rect.contains(pt))
            .and_then(|h| match button {
                MouseButton::Left => h.action.clone(),
                MouseButton::Right => h.right_action.clone(),
                _ => None,
            });
        let Some(action) = hit else {
            if matches!(self.focus, Some(Focus::Field(_))) {
                self.focus = None;
                return true;
            }
            return false;
        };
        self.run_action(action, Some(pt), atlas, scale);
        true
    }

    fn run_action(&mut self, action: Action, pt: Option<Pos>, atlas: &mut FontAtlas, scale: f32) {
        match action {
            Action::TogglePin => {
                if !self.wayland_session {
                    self.pinned = !self.pinned;
                    self.pin_dirty = true;
                }
            }
            Action::ToggleCfg => self.set_settings(!self.settings),
            Action::DropClick => self.choose_files(),
            Action::ResumeWaiting => self.resume_waiting(),
            Action::ReviewHeld(target) => self.open_held_review(target),
            Action::KeepHeld => self.finish_held_review(false),
            Action::HeldPrimary => self.held_review_primary(),
            Action::UnitClick(index, up) => self.step_unit(index, up),
            Action::RowClick(id) => {
                if let Some(item) = self.items.iter().find(|i| i.id == id).cloned() {
                    self.activate(&item);
                }
            }
            Action::RowNew(id) => self.row_new(id),
            Action::RowArmDelete(id) => self.row_arm_delete(id),
            Action::RowConfirmDelete(id) => self.row_confirm_delete(id),
            Action::ShowOlder => {
                self.visible_count += 100;
            }
            Action::ClearQueue => self.clear_pending_work(),
            Action::FocusField(idx, text_x) => {
                self.focus = Some(Focus::Field(idx));
                self.dragging_field = Some(idx);
                self.fields[idx].text_x = text_x;
                if let Some(pt) = pt {
                    let pos = self.char_at_x(idx, pt.x - text_x, atlas, scale);
                    self.fields[idx].set_caret(pos);
                }
            }
            Action::ToggleRemember => {
                self.remember = !self.remember;
            }
            Action::Connect => self.submit_connect(),
            Action::UseSaved => self.use_saved(),
            Action::Stop => self.stop(),
            Action::CloseConfirm => self.begin_close(),
            Action::CloseKeep => self.dismiss_close_confirm(),
            Action::Scrollbar {
                thumb_y,
                thumb_h,
                mut drag,
            } => {
                if let Some(pt) = pt {
                    if pt.y >= thumb_y && pt.y <= thumb_y + thumb_h {
                        drag.grab_offset = pt.y - thumb_y;
                    } else {
                        self.drag_scrollbar(drag, pt.y);
                    }
                    self.scroll_drag = Some(drag);
                }
            }
        }
    }

    fn char_at_x(&self, idx: usize, rel_x: f32, atlas: &mut FontAtlas, scale: f32) -> usize {
        let (text, secret) = match idx {
            0 => (&self.bucket, false),
            1 => (&self.key_id, false),
            _ => (&self.key, true),
        };
        let target = (rel_x + self.fields[idx].scroll_x).max(0.0);
        let mut w = 0.0;
        let mut count = 0;
        for ch in text.chars() {
            let cw = atlas.char_advance(if secret { '•' } else { ch }, FONT, scale);
            if w + cw * 0.5 >= target {
                return count;
            }
            w += cw;
            count += 1;
        }
        count
    }

    fn drag_scrollbar(&mut self, drag: ScrollDrag, y: f32) {
        let value = drag.position(y);
        match drag.pane {
            ScrollPane::History => self.list_scroll = value,
            ScrollPane::Settings => self.settings_scroll = value,
            ScrollPane::HeldReview => {
                if let Some(review) = &mut self.held_review {
                    review.scroll = value;
                }
            }
        }
    }

    fn handle_drag(&mut self, pt: Pos, atlas: &mut FontAtlas, scale: f32) -> bool {
        if self.closing || self.close_confirmation {
            return false;
        }
        if let Some(drag) = self.scroll_drag {
            self.drag_scrollbar(drag, pt.y);
            return true;
        }
        if let Some(idx) = self.dragging_field {
            let text_x = self.fields[idx].text_x;
            let pos = self.char_at_x(idx, pt.x - text_x, atlas, scale);
            self.fields[idx].cursor = pos;
            return true;
        }
        false
    }

    fn handle_scroll(&mut self, delta_y: f32) -> bool {
        if self.close_confirmation || self.closing {
            return false;
        }
        if self.tooltip_shown && self.tooltip_last_start > 0 {
            let old = self.tooltip_first_line;
            let steps = (delta_y.abs() / 16.0).ceil() as usize;
            self.tooltip_first_line = if delta_y >= 0.0 {
                old.saturating_sub(steps)
            } else {
                old.saturating_add(steps).min(self.tooltip_last_start)
            };
            return old != self.tooltip_first_line;
        }
        if let Some(review) = &mut self.held_review {
            let old = review.scroll;
            review.scroll = (review.scroll - delta_y).clamp(0.0, review.max_scroll);
            return old != review.scroll;
        }
        if self.settings && self.settings_max_scroll > 0.0 {
            self.settings_scroll =
                (self.settings_scroll - delta_y).clamp(0.0, self.settings_max_scroll);
            return true;
        }
        if !self.settings && self.list_max_scroll > 0.0 {
            self.list_scroll = (self.list_scroll - delta_y).clamp(0.0, self.list_max_scroll);
            return true;
        }
        false
    }

    fn scroll_focus_into_view(&mut self) {
        let Some(focus) = self.focus else {
            return;
        };
        match focus {
            Focus::Row(id) => {
                if self.list_rect.h <= 0.0 {
                    return;
                }
                let (indices, _) = self.visible_item_indices();
                if let Some(pos) = indices.iter().position(|&idx| self.items[idx].id == id) {
                    let top = pos as f32 * ROW_HEIGHT;
                    let bottom = top + ROW_HEIGHT;
                    if top < self.list_scroll {
                        self.list_scroll = top;
                    } else if bottom > self.list_scroll + self.list_rect.h {
                        self.list_scroll =
                            (bottom - self.list_rect.h).clamp(0.0, self.list_max_scroll);
                    }
                }
            }
            Focus::ShowOlder => {
                self.list_scroll = self.list_max_scroll;
            }
            Focus::ClearQueue | Focus::Field(_) | Focus::Remember => {
                if self.settings_rect.h <= 0.0 {
                    return;
                }
                if let Some(&(top, bottom)) = self.settings_focus_y.get(&focus) {
                    if top < self.settings_scroll {
                        self.settings_scroll = top;
                    } else if bottom > self.settings_scroll + self.settings_rect.h {
                        self.settings_scroll =
                            (bottom - self.settings_rect.h).clamp(0.0, self.settings_max_scroll);
                    }
                }
            }
            _ => {}
        }
    }

    fn handle_key(&mut self, key: Key, text: Option<&str>, repeat: bool) -> bool {
        if self.closing {
            return false;
        }
        let mods = self.modifiers.state();
        // Exclude AltGr (Ctrl+Alt on Windows European keyboards) from Ctrl shortcuts (O0-6/N0-5).
        let ctrl = (mods.control_key() && !mods.alt_key()) || mods.super_key();
        let shift = mods.shift_key();

        // Modal close dialog intercepts all keyboard input (even if a storage Fatal event arrived
        // while the close prompt was already visible, S2-4).
        if self.close_confirmation {
            match key {
                Key::Named(NamedKey::Escape) => {
                    self.dismiss_close_confirm();
                    return true;
                }
                Key::Named(NamedKey::Tab) => {
                    self.focus = match self.focus {
                        Some(Focus::CloseConfirm) => Some(Focus::CloseKeep),
                        _ => Some(Focus::CloseConfirm),
                    };
                    return true;
                }
                Key::Named(NamedKey::Enter | NamedKey::Space) => {
                    if repeat {
                        return true;
                    }
                    if self.focus == Some(Focus::CloseConfirm) {
                        self.begin_close();
                    } else {
                        self.dismiss_close_confirm();
                    }
                    return true;
                }
                _ => return true,
            }
        }
        if self.fatal.is_some() {
            return false;
        }
        if self.held_review.is_some() {
            match key {
                Key::Named(NamedKey::Escape) => self.finish_held_review(false),
                Key::Named(NamedKey::Tab) => {
                    self.focus = Some(if self.focus != Some(Focus::HeldPrimary) {
                        Focus::HeldPrimary
                    } else {
                        Focus::KeepHeld
                    });
                }
                Key::Named(NamedKey::Enter | NamedKey::Space) if !repeat => match self.focus {
                    Some(Focus::HeldPrimary) => self.held_review_primary(),
                    Some(Focus::KeepHeld) => self.finish_held_review(false),
                    _ => {}
                },
                Key::Named(NamedKey::ArrowUp) => {
                    self.handle_scroll(24.0);
                }
                Key::Named(NamedKey::ArrowDown) => {
                    self.handle_scroll(-24.0);
                }
                Key::Named(NamedKey::PageUp) => {
                    self.handle_scroll(120.0);
                }
                Key::Named(NamedKey::PageDown) => {
                    self.handle_scroll(-120.0);
                }
                _ => {}
            }
            return true;
        }

        // Escape clears armed delete or exits settings
        if key == Key::Named(NamedKey::Escape) {
            if self.delete_armed.take().is_some() {
                return true;
            }
            if self.settings && self.connected.is_some() {
                self.set_settings(false);
                return true;
            }
            return false;
        }

        // Tab cycles keyboard focus and scrolls the focused control into view
        if key == Key::Named(NamedKey::Tab) {
            let order = self.focus_order();
            if order.is_empty() {
                return false;
            }
            let next = match self.focus.and_then(|f| order.iter().position(|x| *x == f)) {
                Some(i) if shift => order[(i + order.len() - 1) % order.len()],
                Some(i) => order[(i + 1) % order.len()],
                None if shift => *order.last().unwrap(),
                None => order[0],
            };
            self.focus = Some(next);
            self.scroll_focus_into_view();
            return true;
        }

        // Text editing inside a focused settings field
        if let Some(Focus::Field(idx)) = self.focus
            && self.settings
            && !self.busy
        {
            match key {
                Key::Named(NamedKey::Enter) => {
                    if !repeat {
                        self.submit_connect();
                    }
                    return true;
                }
                Key::Named(NamedKey::Backspace) => {
                    let (s, edit, _) = self.field_mut(idx);
                    edit.clamp(s);
                    if !edit.delete_selection(s) && edit.cursor > 0 {
                        let start = byte_index(s, edit.cursor - 1);
                        let end = byte_index(s, edit.cursor);
                        s.replace_range(start..end, "");
                        edit.set_caret(edit.cursor - 1);
                    }
                    return true;
                }
                Key::Named(NamedKey::Delete) => {
                    let (s, edit, _) = self.field_mut(idx);
                    edit.clamp(s);
                    let len = s.chars().count();
                    if !edit.delete_selection(s) && edit.cursor < len {
                        let start = byte_index(s, edit.cursor);
                        let end = byte_index(s, edit.cursor + 1);
                        s.replace_range(start..end, "");
                    }
                    return true;
                }
                Key::Named(NamedKey::ArrowLeft) => {
                    let (s, edit, _) = self.field_mut(idx);
                    edit.clamp(s);
                    let next = if !shift && edit.has_selection() {
                        edit.selection().0
                    } else {
                        edit.cursor.saturating_sub(1)
                    };
                    edit.cursor = next;
                    if !shift {
                        edit.anchor = next;
                    }
                    return true;
                }
                Key::Named(NamedKey::ArrowRight) => {
                    let (s, edit, _) = self.field_mut(idx);
                    edit.clamp(s);
                    let len = s.chars().count();
                    let next = if !shift && edit.has_selection() {
                        edit.selection().1
                    } else {
                        (edit.cursor + 1).min(len)
                    };
                    edit.cursor = next;
                    if !shift {
                        edit.anchor = next;
                    }
                    return true;
                }
                Key::Named(NamedKey::Home) => {
                    let (_, edit, _) = self.field_mut(idx);
                    edit.cursor = 0;
                    if !shift {
                        edit.anchor = 0;
                    }
                    return true;
                }
                Key::Named(NamedKey::End) => {
                    let (s, edit, _) = self.field_mut(idx);
                    let len = s.chars().count();
                    edit.cursor = len;
                    if !shift {
                        edit.anchor = len;
                    }
                    return true;
                }
                Key::Character(ref c) if ctrl => match c.to_ascii_lowercase().as_str() {
                    "a" => {
                        let (s, edit, _) = self.field_mut(idx);
                        edit.anchor = 0;
                        edit.cursor = s.chars().count();
                        return true;
                    }
                    "c" => {
                        if idx != 2 {
                            let text_copy = {
                                let (s, edit, _) = self.field_mut(idx);
                                edit.selected_text(s).to_owned()
                            };
                            if !text_copy.is_empty() {
                                let _ = self.clipboard.copy(&text_copy, false);
                            }
                        }
                        return true;
                    }
                    "x" => {
                        if idx != 2 {
                            let cut = {
                                let (s, edit, _) = self.field_mut(idx);
                                edit.selected_text(s).to_owned()
                            };
                            // Delete selection only after the clipboard write succeeds (S0-2).
                            if !cut.is_empty() && self.clipboard.copy(&cut, false) {
                                let (s, edit, _) = self.field_mut(idx);
                                edit.delete_selection(s);
                            }
                        }
                        return true;
                    }
                    "v" => {
                        if let Some(pasted) = self.clipboard.paste() {
                            let (s, edit, _) = self.field_mut(idx);
                            edit.insert(s, &pasted);
                        }
                        return true;
                    }
                    _ => return false,
                },
                _ => {
                    if !ctrl
                        && let Some(t) = text
                        && !t.is_empty()
                    {
                        let (s, edit, _) = self.field_mut(idx);
                        edit.insert(s, t);
                        return true;
                    }
                    return false;
                }
            }
        }

        // Row keyboard shortcuts when a file row is focused (`Delete`/`Backspace` = arm/confirm
        // trash on distinct presses, never auto-repeat; `n` / `Shift+Enter` = new link).
        if !self.settings
            && let Some(Focus::Row(id)) = self.focus
        {
            match &key {
                Key::Named(NamedKey::Delete | NamedKey::Backspace) => {
                    if repeat {
                        return true;
                    }
                    self.scroll_focus_into_view();
                    let armed = self
                        .delete_armed
                        .is_some_and(|(aid, at)| aid == id && at.elapsed() < ARM);
                    if armed {
                        self.row_confirm_delete(id);
                    } else {
                        self.row_arm_delete(id);
                    }
                    return true;
                }
                Key::Character(c) if !ctrl && c.eq_ignore_ascii_case("n") => {
                    if !repeat {
                        self.scroll_focus_into_view();
                        self.row_new(id);
                    }
                    return true;
                }
                Key::Named(NamedKey::Enter) if shift => {
                    if !repeat {
                        self.scroll_focus_into_view();
                        self.row_new(id);
                    }
                    return true;
                }
                _ => {}
            }
        }

        // Activate focused control with Enter or Space (guarded by active view; non-unit controls
        // ignore key auto-repeat).
        if matches!(key, Key::Named(NamedKey::Enter | NamedKey::Space))
            && let Some(focus) = self.focus
        {
            if repeat && !matches!(focus, Focus::Unit(_)) {
                return true;
            }
            self.scroll_focus_into_view();
            match focus {
                Focus::Pin => {
                    if !self.wayland_session {
                        self.pinned = !self.pinned;
                        self.pin_dirty = true;
                    }
                    return true;
                }
                Focus::Cfg => {
                    self.set_settings(!self.settings);
                    return true;
                }
                Focus::DropZone if !self.settings => {
                    self.choose_files();
                    return true;
                }
                Focus::ResumeWaiting if !self.settings && self.waiting_action() => {
                    self.resume_waiting();
                    return true;
                }
                Focus::ReviewHeld if !self.settings => {
                    if let Some(Action::ReviewHeld(target)) = self
                        .hits
                        .iter()
                        .filter_map(|hit| hit.action.as_ref())
                        .find(|action| matches!(action, Action::ReviewHeld(_)))
                        .cloned()
                    {
                        self.open_held_review(target);
                    }
                    return true;
                }
                Focus::Unit(i) if !self.settings => {
                    self.step_unit(i, !shift);
                    return true;
                }
                Focus::Row(id) if !self.settings => {
                    if let Some(item) = self.items.iter().find(|i| i.id == id).cloned() {
                        self.activate(&item);
                    }
                    return true;
                }
                Focus::ShowOlder if !self.settings => {
                    self.visible_count += 100;
                    return true;
                }
                Focus::ClearQueue if self.settings => {
                    self.clear_pending_work();
                    return true;
                }
                Focus::Remember if self.settings && !self.busy => {
                    self.remember = !self.remember;
                    return true;
                }
                Focus::Connect if self.settings => {
                    self.submit_connect();
                    return true;
                }
                Focus::UseSaved if self.settings && self.use_saved_enabled() => {
                    self.use_saved();
                    return true;
                }
                Focus::Stop => {
                    self.stop();
                    return true;
                }
                _ => {}
            }
        }

        // PageUp/PageDown scroll whichever view is currently open
        let page = if self.settings {
            self.settings_rect.h
        } else {
            self.list_rect.h
        };
        match key {
            Key::Named(NamedKey::PageDown) if page > 0.0 => self.handle_scroll(-page * 0.8),
            Key::Named(NamedKey::PageUp) if page > 0.0 => self.handle_scroll(page * 0.8),
            _ => false,
        }
    }

    fn focus_order(&self) -> Vec<Focus> {
        let mut order = Vec::new();
        if !self.wayland_session {
            order.push(Focus::Pin);
        }
        order.push(Focus::Cfg);
        if self.settings {
            if !self.queue.is_empty()
                || !self.held.is_empty()
                || !self.actionable_pending_sign_items().is_empty()
            {
                order.push(Focus::ClearQueue);
            }
            if !self.busy {
                order.extend([
                    Focus::Field(0),
                    Focus::Field(1),
                    Focus::Field(2),
                    Focus::Remember,
                ]);
                if self.connect_ready() {
                    order.push(Focus::Connect);
                }
                if self.saved_key_available {
                    order.push(Focus::UseSaved);
                }
            }
        } else {
            order.push(Focus::DropZone);
            if self.waiting_action() {
                order.push(Focus::ResumeWaiting);
            }
            let connected = self.connected_bucket();
            if !self.busy
                && self
                    .held
                    .iter()
                    .any(|(_, bucket)| connected.as_ref() != Some(bucket))
            {
                order.push(Focus::ReviewHeld);
            }
            order.extend([Focus::Unit(0), Focus::Unit(1), Focus::Unit(2)]);
            let (indices, total) = self.visible_item_indices();
            for idx in indices {
                order.push(Focus::Row(self.items[idx].id));
            }
            if total > self.visible_count {
                order.push(Focus::ShowOlder);
            }
        }
        if self.can_stop() {
            order.push(Focus::Stop);
        }
        order
    }

    fn next_wakeup(&self, now: Instant) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        let mut consider = |t: Instant| {
            earliest = Some(match earliest {
                Some(cur) => cur.min(t),
                None => t,
            });
        };
        if self.smoke {
            consider(self.anchor.1 + Duration::from_secs(self.smoke_seconds));
        }
        if self.closing {
            consider(now + Duration::from_millis(100));
        }
        if self.busy {
            consider(now + PROGRESS_POLL);
        }
        if let Some((_, at)) = &self.flashed {
            consider(*at + FLASH);
        }
        if let Some((_, at)) = &self.delete_armed {
            consider(*at + ARM);
        }
        if self.tooltip_key.is_some() && !self.tooltip_shown {
            consider(self.tooltip_since + TOOLTIP_DELAY);
        }
        if let Some(tick) = self.next_link_tick {
            consider(tick);
        }
        earliest
    }
}

impl Drop for App {
    fn drop(&mut self) {
        if let Some(worker) = &mut self.worker {
            worker.cancel.cancel();
            worker.commands.take();
        }
    }
}

struct Runner {
    app: App,
    atlas: FontAtlas,
    canvas: Canvas,
    window: Option<Arc<Window>>,
    _context: Option<softbuffer::Context<Arc<Window>>>,
    surface: Option<softbuffer::Surface<Arc<Window>, Arc<Window>>>,
    #[cfg(target_os = "linux")]
    proxy: EventLoopProxy<UserEvent>,
    #[cfg(target_os = "linux")]
    portal_queried: bool,
    #[cfg(target_os = "linux")]
    theme_from_winit: bool,
    #[cfg(target_os = "linux")]
    last_min_check: Instant,
    #[cfg(target_os = "linux")]
    focused: bool,
    minimized: bool,
    needs_redraw: bool,
}

impl Runner {
    fn present(&mut self) {
        let Some(window) = &self.window else {
            return;
        };
        let size = window.inner_size();
        if size.width == 0 || size.height == 0 {
            self.minimized = true;
            return;
        }
        #[cfg(target_os = "linux")]
        if self.minimized && !self.app.wayland_session && window.is_minimized() != Some(false) {
            return;
        }
        self.minimized = false;
        let scale = window.scale_factor() as f32;
        if self.canvas.width != size.width
            || self.canvas.height != size.height
            || (self.canvas.scale - scale).abs() > 0.001
        {
            self.canvas.resize(size.width, size.height, scale);
            if let Some(surface) = &mut self.surface
                && let (Some(w), Some(h)) =
                    (NonZeroU32::new(size.width), NonZeroU32::new(size.height))
            {
                let _ = surface.resize(w, h);
            }
        }
        self.app.render_frame(&mut self.canvas, &mut self.atlas);
        if self.app.pin_dirty {
            self.app.pin_dirty = false;
            window.set_window_level(if self.app.pinned {
                WindowLevel::AlwaysOnTop
            } else {
                WindowLevel::Normal
            });
        }
        let cursor = self.app.current_cursor();
        if cursor != self.app.last_cursor {
            self.app.last_cursor = cursor;
            window.set_cursor(cursor);
        }
        if let Some(surface) = &mut self.surface
            && let Ok(mut buf) = surface.buffer_mut()
            && buf.len() == self.canvas.pixels.len()
        {
            buf.copy_from_slice(&self.canvas.pixels);
            let _ = buf.present();
        }
    }
}

impl Runner {
    /// Rate-limited X11-only minimize check for timer and worker wakeups while unfocused, so
    /// minimizing an already-unfocused window is caught before background work repaints it,
    /// without querying X11 on cursor motion or focused/idle waits (O2-5, S3-4).
    #[cfg(target_os = "linux")]
    fn sample_minimized(&mut self, now: Instant) {
        if self.focused
            || self.minimized
            || self.app.wayland_session
            || now.saturating_duration_since(self.last_min_check) < Duration::from_secs(2)
        {
            return;
        }
        self.last_min_check = now;
        if self
            .window
            .as_ref()
            .is_some_and(|w| w.is_minimized() == Some(true))
        {
            self.minimized = true;
            self.app.pointer = None;
            self.app.tooltip_key = None;
            self.app.tooltip_shown = false;
        }
    }
}

impl ApplicationHandler<UserEvent> for Runner {
    fn new_events(&mut self, _event_loop: &ActiveEventLoop, cause: StartCause) {
        if matches!(cause, StartCause::ResumeTimeReached { .. }) {
            let now = Instant::now();
            #[cfg(target_os = "linux")]
            self.sample_minimized(now);
            if self.app.tick(now) || (!self.minimized && self.app.redraw_due(now)) {
                self.needs_redraw = true;
            }
        }
    }

    fn resumed(&mut self, event_loop: &ActiveEventLoop) {
        if self.window.is_some() {
            return;
        }
        let attrs = WindowAttributes::default()
            .with_title("TempShare")
            .with_inner_size(LogicalSize::new(340.0, 480.0))
            .with_min_inner_size(LogicalSize::new(280.0, 300.0));
        let window = match event_loop.create_window(attrs) {
            Ok(w) => Arc::new(w),
            Err(_) => {
                event_loop.exit();
                return;
            }
        };
        match window.theme() {
            Some(Theme::Light) => {
                self.app.dark_mode = false;
                #[cfg(target_os = "linux")]
                {
                    self.theme_from_winit = true;
                }
            }
            Some(Theme::Dark) => {
                self.app.dark_mode = true;
                #[cfg(target_os = "linux")]
                {
                    self.theme_from_winit = true;
                }
            }
            None => {
                self.app.dark_mode = true;
                // Query the XDG Settings portal off the event loop with a bounded 2 s D-Bus
                // timeout (S1-5), waiting up to 150 ms before the first paint so light Linux
                // desktops paint Latte immediately without a Mocha flash (O2-3).
                #[cfg(target_os = "linux")]
                if !self.portal_queried {
                    self.portal_queried = true;
                    let proxy = self.proxy.clone();
                    let (tx, rx) = mpsc::channel();
                    std::thread::spawn(move || {
                        let result = detect_system_dark_mode(Duration::from_secs(2));
                        let _ = tx.send(result);
                        // Always deliver via UserEvent too so a reply arriving right at the 150 ms
                        // deadline cannot be dropped; equality check prevents duplicate repaints (S3-3).
                        if let Some(dark) = result {
                            let _ = proxy.send_event(UserEvent::ThemeDark(dark));
                        }
                    });
                    if let Ok(Some(dark)) = rx.recv_timeout(Duration::from_millis(150)) {
                        self.app.dark_mode = dark;
                    }
                }
            }
        }
        let context = softbuffer::Context::new(window.clone()).ok();
        let surface = context
            .as_ref()
            .and_then(|ctx| softbuffer::Surface::new(ctx, window.clone()).ok());
        self.window = Some(window);
        self._context = context;
        self.surface = surface;
        self.needs_redraw = true;
    }

    fn user_event(&mut self, _event_loop: &ActiveEventLoop, event: UserEvent) {
        match event {
            UserEvent::Wake => self.needs_redraw = true,
            #[cfg(target_os = "linux")]
            UserEvent::ThemeDark(dark) => {
                if !self.theme_from_winit && self.app.dark_mode != dark {
                    self.app.dark_mode = dark;
                    self.needs_redraw = true;
                }
            }
        }
    }

    fn window_event(
        &mut self,
        _event_loop: &ActiveEventLoop,
        _window_id: WindowId,
        event: WindowEvent,
    ) {
        let scale = self
            .window
            .as_ref()
            .map_or(1.0, |w| w.scale_factor() as f32);
        match event {
            WindowEvent::CloseRequested => {
                self.app.request_close();
                self.needs_redraw = true;
            }
            WindowEvent::Resized(size) => {
                if size.width == 0 || size.height == 0 {
                    self.minimized = true;
                    self.app.pointer = None;
                    self.app.tooltip_key = None;
                    self.app.tooltip_shown = false;
                } else {
                    self.minimized = false;
                    self.app.recompute_link_tick(Instant::now());
                    self.needs_redraw = true;
                }
            }
            WindowEvent::Occluded(occluded) => {
                if occluded {
                    self.minimized = self
                        .window
                        .as_ref()
                        .is_some_and(|w| w.is_minimized() == Some(true));
                    if self.minimized {
                        self.app.pointer = None;
                        self.app.tooltip_key = None;
                        self.app.tooltip_shown = false;
                    }
                } else if self.minimized {
                    self.minimized = false;
                    self.app.recompute_link_tick(Instant::now());
                    self.needs_redraw = true;
                }
            }
            WindowEvent::Focused(focused) => {
                #[cfg(target_os = "linux")]
                {
                    self.focused = focused;
                }
                if focused {
                    if self.minimized {
                        self.minimized = false;
                        self.app.recompute_link_tick(Instant::now());
                        self.needs_redraw = true;
                    }
                } else if self
                    .window
                    .as_ref()
                    .is_some_and(|w| w.is_minimized() == Some(true))
                {
                    self.minimized = true;
                    self.app.pointer = None;
                    self.app.tooltip_key = None;
                    self.app.tooltip_shown = false;
                }
            }
            WindowEvent::ScaleFactorChanged { .. } => {
                self.needs_redraw = true;
            }
            WindowEvent::ThemeChanged(theme) => {
                #[cfg(target_os = "linux")]
                {
                    self.theme_from_winit = true;
                }
                self.app.dark_mode = theme != Theme::Light;
                self.needs_redraw = true;
            }
            WindowEvent::CursorMoved { position, .. } => {
                let pt = Pos {
                    x: position.x as f32 / scale,
                    y: position.y as f32 / scale,
                };
                self.app.pointer = Some(pt);
                let dragged =
                    self.app.mouse_down && self.app.handle_drag(pt, &mut self.atlas, scale);
                let new_idx = self.app.hover_hit_index(Some(pt));
                if dragged || new_idx != self.app.last_hover_idx || self.app.tooltip_shown {
                    if new_idx != self.app.last_hover_idx {
                        self.app.tooltip_shown = false;
                        self.app.tooltip_since = Instant::now();
                    }
                    self.needs_redraw = true;
                }
            }
            WindowEvent::CursorLeft { .. } => {
                self.app.pointer = None;
                self.app.tooltip_key = None;
                self.app.tooltip_shown = false;
                if self.app.last_hover_idx.is_some() {
                    self.app.last_hover_idx = None;
                    self.needs_redraw = true;
                }
            }
            WindowEvent::MouseInput { state, button, .. } => match state {
                ElementState::Pressed => {
                    if button == MouseButton::Left {
                        self.app.mouse_down = true;
                    }
                    if let Some(pt) = self.app.pointer
                        && self.app.handle_click(pt, button, &mut self.atlas, scale)
                    {
                        self.needs_redraw = true;
                    }
                }
                ElementState::Released => {
                    if button == MouseButton::Left {
                        self.app.mouse_down = false;
                        self.app.dragging_field = None;
                        self.app.scroll_drag = None;
                        // Re-arm hover tooltip even if the cursor does not move after clicking (N1-5).
                        if self.app.last_hover_idx.is_some() {
                            self.needs_redraw = true;
                        }
                    }
                }
            },
            WindowEvent::MouseWheel { delta, .. } => {
                let dy = match delta {
                    MouseScrollDelta::LineDelta(_, y) => y * 36.0,
                    MouseScrollDelta::PixelDelta(pos) => pos.y as f32 / scale,
                };
                if self.app.handle_scroll(dy) {
                    self.needs_redraw = true;
                }
            }
            WindowEvent::ModifiersChanged(mods) => {
                self.app.modifiers = mods;
            }
            WindowEvent::KeyboardInput { event, .. } if event.state == ElementState::Pressed => {
                if self
                    .app
                    .handle_key(event.logical_key, event.text.as_deref(), event.repeat)
                {
                    self.needs_redraw = true;
                }
            }
            WindowEvent::HoveredFile(_) => {
                self.app.hovered_files += 1;
                self.needs_redraw = true;
            }
            WindowEvent::HoveredFileCancelled => {
                self.app.hovered_files = 0;
                self.needs_redraw = true;
            }
            WindowEvent::DroppedFile(path) => {
                self.app.accept_drop(path);
                self.needs_redraw = true;
            }
            WindowEvent::RedrawRequested => {
                self.present();
            }
            _ => {}
        }
    }

    fn about_to_wait(&mut self, event_loop: &ActiveEventLoop) {
        let now = Instant::now();
        let changed = self.app.events();
        if self.app.advance() || changed {
            self.needs_redraw = true;
            // Worker-driven repaints check minimize like timer wakeups do (S3-4).
            #[cfg(target_os = "linux")]
            self.sample_minimized(now);
        }
        if self.app.smoke
            && !self.app.closing
            && now.saturating_duration_since(self.app.anchor.1)
                >= Duration::from_secs(self.app.smoke_seconds)
        {
            self.app.begin_close();
            self.needs_redraw = true;
        }
        if self.app.closing
            && self
                .app
                .worker
                .as_ref()
                .is_none_or(|w| w.finished.load(Ordering::Acquire))
        {
            self.app.allow_close = true;
            event_loop.exit();
            return;
        }
        // Advance timers outside painting so a 0x0 minimized window never spins on a past tick.
        if self.app.tick(now) {
            self.needs_redraw = true;
        }
        let minimized = self.minimized;
        if !minimized && self.app.redraw_due(now) {
            self.needs_redraw = true;
        }
        if self.needs_redraw && !minimized {
            self.needs_redraw = false;
            if let Some(window) = &self.window {
                window.request_redraw();
            }
        }
        let wakeup = if minimized {
            if self.app.smoke {
                Some(self.app.anchor.1 + Duration::from_secs(self.app.smoke_seconds))
            } else if self.app.closing {
                Some(now + Duration::from_millis(100))
            } else {
                None
            }
        } else {
            self.app.next_wakeup(now)
        };
        match wakeup {
            Some(deadline) => event_loop.set_control_flow(ControlFlow::WaitUntil(deadline)),
            None => event_loop.set_control_flow(ControlFlow::Wait),
        }
    }
}

/// On Linux, `winit 0.30` supports file drag-and-drop and `set_window_level` (`pin`) on
/// X11/XWayland, not native Wayland. Prefer X11 only when `DISPLAY` is set,
/// `libxkbcommon-x11` is loadable, AND `XOpenDisplay` confirms an actual X11 connection;
/// otherwise omit `.with_x11()` so `winit` falls back cleanly to Wayland (S1-3, N1-2).
#[cfg(target_os = "linux")]
fn prefer_x11() -> bool {
    let Some(display) = std::env::var_os("DISPLAY").filter(|v| !v.is_empty()) else {
        return false;
    };
    probe_x11_display(&display)
}

#[cfg(target_os = "linux")]
fn probe_x11_display(display: &std::ffi::OsStr) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let Ok(c_display) = CString::new(display.as_bytes()) else {
        return false;
    };
    unsafe extern "C" {
        fn dlopen(
            filename: *const core::ffi::c_char,
            flags: core::ffi::c_int,
        ) -> *mut core::ffi::c_void;
        fn dlsym(
            handle: *mut core::ffi::c_void,
            symbol: *const core::ffi::c_char,
        ) -> *mut core::ffi::c_void;
        fn dlclose(handle: *mut core::ffi::c_void) -> core::ffi::c_int;
    }
    const RTLD_LAZY: core::ffi::c_int = 1;
    let mut has_xkb_x11 = false;
    for name in [c"libxkbcommon-x11.so.0", c"libxkbcommon-x11.so"] {
        // SAFETY: static NUL-terminated C string passed to libc `dlopen`/`dlclose`.
        let handle = unsafe { dlopen(name.as_ptr(), RTLD_LAZY) };
        if !handle.is_null() {
            unsafe { dlclose(handle) };
            has_xkb_x11 = true;
            break;
        }
    }
    if !has_xkb_x11 {
        return false;
    }
    for name in [c"libX11.so.6", c"libX11.so"] {
        // SAFETY: static NUL-terminated C string; resolved function pointers match libX11 ABI.
        let handle = unsafe { dlopen(name.as_ptr(), RTLD_LAZY) };
        if handle.is_null() {
            continue;
        }
        let open_sym = unsafe { dlsym(handle, c"XOpenDisplay".as_ptr()) };
        let close_sym = unsafe { dlsym(handle, c"XCloseDisplay".as_ptr()) };
        let connected = if !open_sym.is_null() && !close_sym.is_null() {
            type XOpenDisplayFn =
                unsafe extern "C" fn(*const core::ffi::c_char) -> *mut core::ffi::c_void;
            type XCloseDisplayFn = unsafe extern "C" fn(*mut core::ffi::c_void) -> core::ffi::c_int;
            let x_open: XOpenDisplayFn = unsafe { std::mem::transmute(open_sym) };
            let x_close: XCloseDisplayFn = unsafe { std::mem::transmute(close_sym) };
            let dpy = unsafe { x_open(c_display.as_ptr()) };
            if !dpy.is_null() {
                unsafe { x_close(dpy) };
                true
            } else {
                false
            }
        } else {
            false
        };
        unsafe { dlclose(handle) };
        return connected;
    }
    false
}

/// Reads `org.freedesktop.appearance` `color-scheme` from the XDG Settings portal on Linux
/// with a bounded D-Bus method timeout (`1` = dark, `2` = light).
#[cfg(target_os = "linux")]
fn detect_system_dark_mode(timeout: Duration) -> Option<bool> {
    let conn = zbus::blocking::connection::Builder::session()
        .ok()?
        .method_timeout(timeout)
        .build()
        .ok()?;
    let reply = conn
        .call_method(
            Some("org.freedesktop.portal.Desktop"),
            "/org/freedesktop/portal/desktop",
            Some("org.freedesktop.portal.Settings"),
            "ReadOne",
            &("org.freedesktop.appearance", "color-scheme"),
        )
        .ok()?;
    let value: zbus::zvariant::OwnedValue = reply.body().deserialize().ok()?;
    let scheme = u32::try_from(&value).ok()?;
    match scheme {
        1 => Some(true),
        2 => Some(false),
        _ => None,
    }
}

pub fn run(storage: Result<(Store, Journal), String>, smoke: bool) -> Result<(), String> {
    let (event_loop, wayland_session) = {
        #[cfg(target_os = "linux")]
        {
            use winit::platform::wayland::EventLoopExtWayland;
            use winit::platform::x11::EventLoopBuilderExtX11;
            let mut builder = EventLoop::<UserEvent>::with_user_event();
            if prefer_x11() {
                builder.with_x11();
            }
            let el = builder
                .build()
                .map_err(|e| format!("Cannot create window event loop: {e}"))?;
            let is_wayland = el.is_wayland();
            (el, is_wayland)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let el = EventLoop::<UserEvent>::with_user_event()
                .build()
                .map_err(|e| format!("Cannot create window event loop: {e}"))?;
            (el, false)
        }
    };
    let proxy: EventLoopProxy<UserEvent> = event_loop.create_proxy();
    #[cfg(target_os = "linux")]
    let runner_proxy = proxy.clone();
    let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        let _ = proxy.send_event(UserEvent::Wake);
    });
    let mut app = App::create(storage, smoke, wake);
    app.wayland_session = wayland_session;
    let mut runner = Runner {
        app,
        atlas: FontAtlas::new(),
        canvas: Canvas::new(0, 0, 1.0),
        window: None,
        _context: None,
        surface: None,
        #[cfg(target_os = "linux")]
        proxy: runner_proxy,
        #[cfg(target_os = "linux")]
        portal_queried: false,
        #[cfg(target_os = "linux")]
        theme_from_winit: false,
        #[cfg(target_os = "linux")]
        last_min_check: Instant::now(),
        #[cfg(target_os = "linux")]
        focused: true,
        minimized: false,
        needs_redraw: true,
    };
    event_loop
        .run_app(&mut runner)
        .map_err(|e| format!("Window loop failed: {e}"))
}

fn retry_allowed(item: &Item) -> bool {
    !item.source_changed
        && matches!(
            item.state,
            State::Queued | State::Uncertain | State::NeedsAttention
        )
        || (item.state == State::Uploaded
            && item.generation.is_none()
            && item.pending_generation.is_none())
}

fn blocked(item: &Item) -> bool {
    matches!(
        item.state,
        State::Deleted | State::Deleting | State::Uploading
    )
}

#[derive(Debug, PartialEq)]
enum Drift {
    Steady,
    Forward,
    Backward,
}

/// Compares wall time with the monotonic expectation, allowing 5 s of jitter.
fn clock_drift(now: i64, expected: i64) -> Drift {
    if now < expected - 5 {
        Drift::Backward
    } else if now > expected + 5 {
        Drift::Forward
    } else {
        Drift::Steady
    }
}

/// Cheap checks before a file joins the queue; the worker re-checks and hashes it later.
fn check_path(path: &Path) -> Result<(), &'static str> {
    let meta = std::fs::metadata(path).map_err(|_| "not found")?;
    if meta.is_dir() {
        return Err("folder");
    }
    if !meta.is_file() {
        return Err("not a regular file");
    }
    if meta.len() > MAX_FILE_SIZE {
        return Err("over 100 MiB");
    }
    if path.file_name().and_then(|n| n.to_str()).is_none() {
        return Err("name is not valid Unicode");
    }
    Ok(())
}

fn push_unique(into: &mut Vec<Uuid>, ids: Vec<Uuid>) {
    for id in ids {
        if !into.contains(&id) {
            into.push(id);
        }
    }
}

/// Puts handed-back paths first, keeping every waiting path once. Nothing is cut: one
/// command takes at most 100 files, so a longer queue is simply sent in parts.
fn merge_back(mut back: Vec<PathBuf>, queue: Vec<PathBuf>) -> Vec<PathBuf> {
    back.retain(|p| !queue.contains(p));
    back.extend(queue);
    back
}

fn classify(paths: &[PathBuf], check: &dyn Fn(&Path) -> Result<(), &'static str>) -> Intake {
    let mut intake = Intake {
        accepted: Vec::new(),
        skipped: Vec::new(),
        bucket: None,
    };
    for path in paths {
        match check(path) {
            Ok(()) => intake.accepted.push(path.clone()),
            Err(reason) => intake
                .skipped
                .push(format!("{} ({reason})", display_name(path))),
        }
    }
    intake
}

fn display_name(path: &Path) -> String {
    path.file_name()
        .unwrap_or(path.as_os_str())
        .to_string_lossy()
        .into_owned()
}

fn connection_hint(files: &[(PathBuf, Bucket)]) -> String {
    if let Some((_, bucket)) = files.first()
        && files.iter().all(|(_, origin)| origin == bucket)
    {
        format!("connect to {}", bucket.1)
    } else {
        "connect to an original bucket".into()
    }
}

fn starts_with_unicode_escape(text: &str) -> bool {
    let Some(rest) = text.strip_prefix("[U+") else {
        return false;
    };
    let digits = rest
        .bytes()
        .take(7)
        .take_while(u8::is_ascii_hexdigit)
        .count();
    (4..=6).contains(&digits) && rest.as_bytes().get(digits) == Some(&b']')
}

fn escape_for_display<'a>(text: &'a str, atlas: &FontAtlas) -> Cow<'a, str> {
    use std::fmt::Write as _;
    let needs_escape = |index: usize, ch: char| {
        ch.is_control()
            || (ch != ' ' && !atlas.has_glyph(ch))
            || (ch == '[' && starts_with_unicode_escape(&text[index..]))
    };
    let Some((start, _)) = text
        .char_indices()
        .find(|&(index, ch)| needs_escape(index, ch))
    else {
        return Cow::Borrowed(text);
    };
    let mut label = text[..start].to_owned();
    for (offset, ch) in text[start..].char_indices() {
        if needs_escape(start + offset, ch) {
            let _ = write!(label, "[U+{:04X}]", u32::from(ch));
        } else {
            label.push(ch);
        }
    }
    Cow::Owned(label)
}

/// Wrap at a glyph boundary and mark spaces only when they would disappear at a line edge.
fn wrap_review_path(path: &Path, atlas: &mut FontAtlas, scale: f32, width: f32) -> Vec<String> {
    let raw = path.to_string_lossy();
    let label = escape_for_display(&raw, atlas);
    let mut chars = label.chars().peekable();
    let space = atlas.char_advance(' ', FONT, scale);
    let mut lines = Vec::new();
    let mut line = String::new();
    let mut used = 0.0;
    while let Some(ch) = chars.next() {
        let edge_space = ch == ' '
            && (line.is_empty()
                || chars.peek().is_none_or(|&next| {
                    used + space + atlas.char_advance(next, FONT, scale) > width
                }));
        let mut bytes = [0; 4];
        let shown = if edge_space {
            "[U+0020]"
        } else {
            ch.encode_utf8(&mut bytes)
        };
        for glyph in shown.chars() {
            let advance = atlas.char_advance(glyph, FONT, scale);
            if !line.is_empty() && used + advance > width {
                lines.push(std::mem::take(&mut line));
                used = 0.0;
            }
            line.push(glyph);
            used += advance;
        }
    }
    lines.push(line);
    lines
}

fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

fn percent(sent: u64, size: u64) -> u64 {
    sent.saturating_mul(100)
        .checked_div(size)
        .map_or(100, |p| p.min(100))
}

fn time_left(seconds: i64) -> String {
    let seconds = seconds.max(0);
    if seconds < 3600 {
        format!("{}m left", (seconds / 60).max(1))
    } else if seconds < 2 * 86400 {
        format!("{}h left", seconds / 3600)
    } else {
        format!("{}d left", seconds / 86400)
    }
}

/// One step up or down, held inside the unit's range.
fn step(amount: u32, unit: &Unit, up: bool) -> u32 {
    if up {
        amount.saturating_add(unit.step).min(unit.max)
    } else {
        amount.saturating_sub(unit.step).max(unit.min)
    }
}

/// The largest unit that divides the length evenly.
fn split(minutes: u32) -> (u32, &'static Unit) {
    let unit = UNITS
        .iter()
        .rev()
        .find(|u| minutes.is_multiple_of(u.minutes))
        .unwrap_or(&UNITS[0]);
    (minutes / unit.minutes, unit)
}

fn duration_label(minutes: u32) -> String {
    let (amount, unit) = split(minutes);
    let name = match unit.suffix {
        "d" => "day",
        "h" => "hour",
        _ => "minute",
    };
    format!("{amount}-{name}")
}

fn short_duration(minutes: u32) -> String {
    let (amount, unit) = split(minutes);
    format!("{amount}{}", unit.suffix)
}

fn expiry(timestamp: i64) -> String {
    Local
        .timestamp_opt(timestamp, 0)
        .single()
        .map(|t| t.format("%d %b %Y, %H:%M").to_string())
        .unwrap_or_else(|| "at an unknown time".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use winit::keyboard::ModifiersState;

    struct FakeClipboard {
        fail_copy: bool,
        last_text: Arc<Mutex<Option<(String, bool)>>>,
        paste_text: Option<String>,
    }

    impl ClipboardBackend for FakeClipboard {
        fn copy(&mut self, text: &str, sensitive: bool) -> bool {
            if self.fail_copy {
                return false;
            }
            *self.last_text.lock().unwrap() = Some((text.to_owned(), sensitive));
            true
        }
        fn paste(&mut self) -> Option<String> {
            self.paste_text.clone()
        }
    }

    #[test]
    fn compact_labels() {
        assert_eq!(time_left(30), "1m left");
        assert_eq!(time_left(5400), "1h left");
        assert_eq!(time_left(3 * 86400), "3d left");
        assert_eq!(percent(50, 200), 25);
        assert_eq!(percent(0, 0), 100);
        assert_eq!(duration_label(1440), "1-day");
        assert_eq!(duration_label(45), "45-minute");
        assert_eq!(short_duration(10080), "7d");
        assert_eq!(short_duration(180), "3h");
        assert_eq!(short_duration(45), "45m");
    }

    #[test]
    fn only_backward_clock_jumps_stop_link_copying() {
        assert_eq!(clock_drift(100, 100), Drift::Steady);
        assert_eq!(clock_drift(104, 100), Drift::Steady);
        assert_eq!(clock_drift(4000, 100), Drift::Forward);
        assert_eq!(clock_drift(50, 100), Drift::Backward);
    }

    #[test]
    fn unusable_paths_are_named_and_skipped() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(check_path(dir.path()), Err("folder"));
        assert_eq!(check_path(&dir.path().join("missing")), Err("not found"));
        let big = dir.path().join("big.bin");
        std::fs::File::create(&big)
            .unwrap()
            .set_len(MAX_FILE_SIZE + 1)
            .unwrap();
        assert_eq!(check_path(&big), Err("over 100 MiB"));
        let ok = dir.path().join("ok.txt");
        std::fs::write(&ok, "x").unwrap();
        assert_eq!(check_path(&ok), Ok(()));
    }

    fn delayed_check() -> (
        impl Fn(&Path) -> Result<(), &'static str> + Send + 'static,
        mpsc::Sender<()>,
    ) {
        let (release, gate) = mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(gate);
        let check = move |_: &Path| {
            let _ = gate.lock().unwrap().recv();
            Ok(())
        };
        (check, release)
    }

    fn drain_one(inbox: &mut Inbox, done: &mpsc::Receiver<()>) -> Vec<Intake> {
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        inbox.drain()
    }

    #[test]
    fn stop_makes_files_still_being_checked_stale() {
        let mut inbox = Inbox::new();
        let (check, release) = delayed_check();
        let (finished, done) = mpsc::channel();
        inbox.submit(
            vec![PathBuf::from("a"), PathBuf::from("b")],
            None,
            check,
            move || finished.send(()).unwrap(),
        );
        assert_eq!(inbox.checking(), 2, "files being checked count as waiting");
        assert_eq!(inbox.cancel(), 2);
        release.send(()).unwrap();
        release.send(()).unwrap();
        assert!(
            drain_one(&mut inbox, &done).is_empty(),
            "no upload after stop"
        );
        assert_eq!(inbox.checking(), 0);
    }

    #[test]
    fn drops_after_stop_still_go_through() {
        let mut inbox = Inbox::new();
        inbox.cancel();
        let (check, release) = delayed_check();
        let (finished, done) = mpsc::channel();
        inbox.submit(vec![PathBuf::from("c")], None, check, move || {
            finished.send(()).unwrap()
        });
        release.send(()).unwrap();
        let fresh = drain_one(&mut inbox, &done);
        assert_eq!(fresh.len(), 1);
        assert_eq!(fresh[0].accepted, vec![PathBuf::from("c")]);
        assert_eq!(inbox.checking(), 0);
    }

    #[test]
    fn stop_during_idle_check_discards_the_old_drop_but_accepts_a_new_one() {
        for click in [false, true] {
            let mut app = test_app();
            let cmds = attach_fake_worker(&mut app);
            let elsewhere = ("held.txt".into(), ("other-id".into(), "other".into()));
            let held = vec![
                ("same-bucket.txt".into(), app.connected_bucket().unwrap()),
                elsewhere.clone(),
            ];
            app.held = held.clone();
            let (check, release) = delayed_check();
            let (done_tx, done) = mpsc::channel();
            app.inbox.submit(
                paths(&["wrong-file.txt"]),
                app.connected_bucket(),
                check,
                move || done_tx.send(()).unwrap(),
            );
            let mut atlas = FontAtlas::new();
            let mut canvas = Canvas::new(280, 300, 1.0);
            app.render_frame(&mut canvas, &mut atlas);
            let stop_hit = app
                .hits
                .iter()
                .find(|hit| matches!(hit.action, Some(Action::Stop)))
                .expect("Stop is visible before a checked file can upload");
            assert_eq!(
                stop_hit.tooltip.as_deref(),
                Some("Discard 1 queued or checking. Keep 2 held.")
            );
            let stop = stop_hit.rect;
            assert!(app.focus_order().contains(&Focus::Stop));
            if click {
                assert!(app.handle_click(
                    Pos {
                        x: stop.center_x(),
                        y: stop.center_y()
                    },
                    MouseButton::Left,
                    &mut atlas,
                    1.0
                ));
            } else {
                app.focus = Some(Focus::Stop);
                assert!(app.handle_key(Key::Named(NamedKey::Enter), None, false));
            }
            assert_eq!(
                app.message,
                "Stopped. 1 waiting file discarded. 2 held files kept."
            );
            assert_eq!(app.held, held);
            assert!(!app.stopping && !app.closing);
            release.send(()).unwrap();
            done.recv_timeout(Duration::from_secs(5)).unwrap();
            app.after_events();
            assert!(!app.advance());
            assert!(cmds.try_recv().is_err());

            app.enqueue(fresh_intake(&app, &["deliberate-file.txt"]));
            assert!(app.advance());
            assert!(
                matches!(cmds.try_recv(), Ok(Command::Upload { paths: sent, .. })
                if sent == paths(&["same-bucket.txt", "deliberate-file.txt"]))
            );
            assert_eq!(app.held, vec![elsewhere]);
        }
    }

    fn test_app() -> App {
        let mut app = App::create(Err("test".into()), true, Arc::new(|| {}));
        app.fatal = None;
        app.busy = false;
        app.connected = Some("bucket".into());
        app.connected_bucket_id = Some("b".into());
        app
    }

    fn paths(names: &[&str]) -> Vec<PathBuf> {
        names.iter().map(PathBuf::from).collect()
    }

    fn fresh_intake(app: &App, names: &[&str]) -> Intake {
        Intake {
            accepted: paths(names),
            skipped: Vec::new(),
            bucket: app.connected_bucket(),
        }
    }

    #[test]
    fn a_late_handback_after_stop_stays_discarded() {
        let mut app = test_app();
        app.busy = true;
        let epoch = app.inbox.generation();
        app.stop();
        app.handle(Event::Requeue(paths(&["a", "b"]), true, epoch));
        app.handle(Event::Busy(false));
        assert!(app.queue.is_empty());
        assert!(!app.paused);
        assert!(
            app.message.contains("2 waiting files discarded"),
            "{}",
            app.message
        );
        app.enqueue(fresh_intake(&app, &["c"]));
        assert_eq!(app.queue, paths(&["c"]), "only the new drop is waiting");
    }

    #[test]
    fn the_large_history_note_survives_commands() {
        let mut app = test_app();
        let file = tempfile::NamedTempFile::new().unwrap();
        let item = Item::prepare(file.path(), "b", "shared-tmp", 60).unwrap();
        app.items = vec![item; LARGE_HISTORY + 1];
        app.handle(Event::Busy(false));
        app.handle(Event::Message("Connected.".into()));
        app.copied = "Link copied.".into();
        let parts = app.footer_parts();
        assert!(
            parts.note.unwrap().contains("8001 files"),
            "shown beside other messages"
        );
        assert_eq!(parts.line, "Connected.");
        app.items.truncate(10);
        assert!(app.footer_parts().note.is_none());
    }

    #[test]
    fn a_handback_without_stop_waits_paused() {
        let mut app = test_app();
        app.queue = paths(&["z"]);
        let epoch = app.inbox.generation();
        app.handle(Event::Requeue(paths(&["a", "b"]), true, epoch));
        assert_eq!(app.queue, paths(&["z"]));
        assert_eq!(app.held.len(), 2);
        assert!(app.paused);
        app.handle(Event::Connection(Some(("b".into(), "bucket".into()))));
        assert!(!app.paused, "reconnecting resumes the queue");
        assert_eq!(app.queue, paths(&["a", "b", "z"]));
    }

    #[test]
    fn stopped_picker_check_does_not_block_a_replacement_picker() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let bucket = app.connected_bucket();
        let (check, release) = delayed_check();
        let (finished, done) = mpsc::channel();
        app.inbox.pick_with(
            bucket.clone(),
            || paths(&["slow.txt"]),
            check,
            move || finished.send(()).unwrap(),
        );
        done.recv_timeout(Duration::from_secs(5))
            .expect("the picker wakes the UI before it starts a slow check");
        assert_eq!(app.inbox.checking(), 1);
        assert!(app.can_stop());
        app.focus = Some(Focus::Stop);
        assert!(app.handle_key(Key::Named(NamedKey::Enter), None, false));
        assert_eq!(app.inbox.checking(), 0);

        let (replacement_tx, replacement_wake) = mpsc::channel();
        app.inbox.pick_with(
            bucket,
            || paths(&["replacement.txt"]),
            |_| Ok(()),
            move || replacement_tx.send(()).unwrap(),
        );
        replacement_wake
            .recv_timeout(Duration::from_secs(5))
            .expect("replacement picker must open while the old check is blocked");
        replacement_wake
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        app.after_events();
        assert!(app.advance());
        assert!(
            matches!(cmds.try_recv(), Ok(Command::Upload { paths: sent, .. })
            if sent == paths(&["replacement.txt"]))
        );

        let (close_tx, close_rx) = mpsc::channel();
        let (cancelled_tx, cancelled) = mpsc::channel();
        app.inbox.pick_with(
            None,
            move || {
                close_rx.recv().unwrap();
                Vec::new()
            },
            |_| Ok(()),
            move || cancelled_tx.send(()).unwrap(),
        );
        release.send(()).unwrap();
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        app.after_events();
        assert!(Inbox::lock(&app.inbox.epoch).picker_open);
        close_tx.send(()).unwrap();
        cancelled.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(!Inbox::lock(&app.inbox.epoch).picker_open);
        app.handle(Event::Busy(false));
        assert!(!app.advance());
        assert!(cmds.try_recv().is_err());
    }

    #[test]
    fn handed_back_files_are_all_kept() {
        let back: Vec<PathBuf> = (0..99).map(|i| PathBuf::from(format!("r{i}"))).collect();
        let queue: Vec<PathBuf> = (0..100).map(|i| PathBuf::from(format!("q{i}"))).collect();
        let merged = merge_back(back.clone(), queue.clone());
        assert_eq!(merged.len(), 199);
        assert_eq!(merged[..99], back[..]);
        let again = merge_back(vec![PathBuf::from("q0")], queue);
        assert_eq!(again.len(), 100, "a path already waiting is kept once");
    }

    #[test]
    fn failed_deletes_are_never_retried_as_uploads() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut item = Item::prepare(file.path(), "b", "shared-tmp", 60).unwrap();
        item.state = State::DeleteFailed;
        assert!(!retry_allowed(&item));
        item.state = State::NeedsAttention;
        assert!(retry_allowed(&item));
        item.source_changed = true;
        assert!(
            !retry_allowed(&item),
            "a changed source is removed, not retried"
        );
    }

    #[test]
    fn duration_steps_stay_in_range() {
        let [m, h, d] = &UNITS;
        assert_eq!(step(55, m, true), 55);
        assert_eq!(step(5, m, false), 5);
        assert_eq!(step(30, m, true), 35);
        assert_eq!(step(23, h, true), 23);
        assert_eq!(step(1, h, false), 1);
        assert_eq!(step(6, d, true), 7);
        assert_eq!(step(7, d, true), 7);
        assert_eq!(step(1, d, false), 1);
        for unit in &UNITS {
            assert!(unit.max * unit.minutes <= 10080);
            assert!(unit.min >= 1);
            assert!(unit.min.is_multiple_of(unit.step));
        }
    }

    #[test]
    fn close_confirmation_blocks_background_hits_keys_and_advance_even_before_redraw() {
        let mut app = test_app();
        let mut canvas = Canvas::new(340, 480, 1.0);
        let mut atlas = FontAtlas::new();
        app.render_frame(&mut canvas, &mut atlas);
        assert!(!app.hits.is_empty());

        // Drop followed immediately by CloseRequested before any redraw must trigger modal.
        app.pending_drops.push(PathBuf::from("a.txt"));
        app.request_close();
        assert!(app.close_confirmation);
        assert!(
            app.hits.is_empty(),
            "stale background hits cleared immediately"
        );
        // Clicking header `cfg` before modal repaints must NOT open settings.
        app.handle_click(
            Pos { x: 315.0, y: 18.0 },
            MouseButton::Left,
            &mut atlas,
            1.0,
        );
        assert!(!app.settings);
        // Queue advancement must stay suspended while modal is open.
        app.queue.push(PathBuf::from("b.txt"));
        assert!(!app.advance());

        // After repainting the modal, only the two modal buttons are clickable.
        app.render_frame(&mut canvas, &mut atlas);
        assert_eq!(app.hits.len(), 2);
        let close_btn = app
            .hits
            .iter()
            .find(|h| matches!(h.action, Some(Action::CloseConfirm)))
            .expect("modal close button hit")
            .rect;
        app.handle_click(
            Pos { x: 315.0, y: 18.0 },
            MouseButton::Left,
            &mut atlas,
            1.0,
        );
        assert!(!app.settings);
        // Escape dismisses the modal AND clears stale modal hits immediately (S0-6).
        app.handle_key(Key::Named(NamedKey::Escape), None, false);
        assert!(!app.close_confirmation);
        assert!(app.hits.is_empty());
        // Clicking the old `close` button coordinates before repaint must NOT close the app.
        app.handle_click(
            Pos {
                x: close_btn.center_x(),
                y: close_btn.center_y(),
            },
            MouseButton::Left,
            &mut atlas,
            1.0,
        );
        assert!(!app.closing, "dismissed modal hits must not dispatch");
    }

    #[test]
    fn large_history_note_fits_minimum_width_without_clipping() {
        let mut app = test_app();
        let file = tempfile::NamedTempFile::new().unwrap();
        let item = Item::prepare(file.path(), "b", "shared-tmp", 60).unwrap();
        app.items = vec![item; LARGE_HISTORY + 6];
        let mut atlas = FontAtlas::new();
        let note = app.history_note().unwrap();
        let (lines, elided) = atlas.wrap(&format!("! {note}"), SMALL, 1.0, 260.0, 2);
        assert!(!elided, "note must not clip at 280 px window width");
        assert!(lines.len() <= 2);
    }

    #[test]
    fn tooltip_redraws_once_and_does_not_spin_and_link_expiry_refreshes_then_sleeps() {
        let mut app = test_app();
        let mut canvas = Canvas::new(340, 480, 1.0);
        let mut atlas = FontAtlas::new();
        // Hover over the drop zone (which carries a tooltip).
        app.pointer = Some(Pos { x: 170.0, y: 65.0 });
        app.render_frame(&mut canvas, &mut atlas);
        assert!(app.tooltip_key.is_some());
        assert!(!app.tooltip_shown);
        // Before delay: not due.
        assert!(!app.redraw_due(app.tooltip_since + Duration::from_millis(100)));
        // At delay: due ONCE.
        let at_due = app.tooltip_since + TOOLTIP_DELAY;
        assert!(app.redraw_due(at_due));
        // Simulate painting after delay: tooltip_shown flips to true and redraw_due becomes false.
        app.tooltip_since = Instant::now() - TOOLTIP_DELAY - Duration::from_millis(10);
        app.render_frame(&mut canvas, &mut atlas);
        assert!(app.tooltip_shown);
        assert!(
            !app.redraw_due(Instant::now()),
            "shown tooltip must not spin"
        );

        // Link expiry schedules a tick, triggers redraw at expiry, then clears once expired.
        app.pointer = None;
        app.tooltip_key = None;
        app.tooltip_shown = false;
        let id = Uuid::new_v4();
        let now_wall = chrono::Utc::now().timestamp();
        let now_mono = Instant::now();
        app.links.insert(
            id,
            AvailableLink {
                link: Link {
                    url: "https://example.invalid/x".into(),
                    issued_at: now_wall - 10,
                    expires_at: now_wall + 5,
                },
                persistent: true,
                deadline: now_mono + Duration::from_secs(5),
            },
        );
        app.recompute_link_tick(now_mono);
        let tick = app.next_link_tick.expect("live link schedules refresh");
        assert!(
            app.redraw_due(tick),
            "reaching deadline must trigger redraw"
        );
        app.recompute_link_tick(now_mono + Duration::from_secs(6));
        assert!(
            app.next_link_tick.is_none(),
            "expired link stops waking the loop"
        );
    }

    #[test]
    fn clipboard_failure_is_reported_truthfully_and_cut_keeps_selection() {
        let mut app = test_app();
        let last = Arc::new(Mutex::new(None));
        app.clipboard = Box::new(FakeClipboard {
            fail_copy: true,
            last_text: last.clone(),
            paste_text: None,
        });
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut item = Item::prepare(file.path(), "b", "shared-tmp", 60).unwrap();
        item.state = State::Ready;
        let id = item.id;
        let now_wall = chrono::Utc::now().timestamp();
        app.items.push(item.clone());
        app.links.insert(
            id,
            AvailableLink {
                link: Link {
                    url: "https://example.invalid/secret".into(),
                    issued_at: now_wall - 5,
                    expires_at: now_wall + 3600,
                },
                persistent: true,
                deadline: Instant::now() + Duration::from_secs(3600),
            },
        );
        app.activate(&item);
        assert!(
            app.copied.is_empty(),
            "must not claim Link copied on failure"
        );
        assert!(app.flashed.is_none());
        assert!(app.alert && app.message.contains("clipboard"));

        // Cut in settings field must preserve text when clipboard fails.
        app.set_settings(true);
        app.bucket = "my-bucket".into();
        app.focus = Some(Focus::Field(0));
        app.fields[0].anchor = 0;
        app.fields[0].cursor = 9;
        app.modifiers = ModifiersState::CONTROL.into();
        app.handle_key(Key::Character("x".into()), None, false);
        assert_eq!(app.bucket, "my-bucket");

        // Now clipboard succeeds: bearer link sets sensitive=true and flashes.
        app.clipboard = Box::new(FakeClipboard {
            fail_copy: false,
            last_text: last.clone(),
            paste_text: None,
        });
        app.set_settings(false);
        app.activate(&item);
        assert_eq!(app.copied, "Link copied.");
        assert_eq!(
            *last.lock().unwrap(),
            Some(("https://example.invalid/secret".into(), true))
        );
    }

    #[test]
    fn field_edit_handles_multibyte_czech_and_windows_altgr() {
        let mut app = test_app();
        app.set_settings(true);
        app.bucket.clear();
        app.focus = Some(Focus::Field(0));
        app.fields[0].set_caret(0);
        // Simulate Windows AltGr (CONTROL | ALT) typing `@`
        app.modifiers = (ModifiersState::CONTROL | ModifiersState::ALT).into();
        app.handle_key(Key::Character("v".into()), Some("@"), false);
        assert_eq!(app.bucket, "@");
        // Multi-byte UTF-8 insert, select, and backspace
        app.modifiers = ModifiersState::empty().into();
        app.handle_key(Key::Character("p".into()), Some("příloha"), false);
        assert_eq!(app.bucket, "@příloha");
        app.handle_key(Key::Named(NamedKey::Backspace), None, false);
        assert_eq!(app.bucket, "@příloh");
    }

    #[test]
    fn keyboard_tab_scrolls_rows_into_view_and_skips_disabled_connect() {
        let mut app = test_app();
        let file = tempfile::NamedTempFile::new().unwrap();
        let template = Item::prepare(file.path(), "b", "shared-tmp", 60).unwrap();
        for _ in 0..20 {
            let mut it = template.clone();
            it.id = Uuid::new_v4();
            app.items.push(it);
        }
        let mut canvas = Canvas::new(280, 300, 1.0);
        let mut atlas = FontAtlas::new();
        app.render_frame(&mut canvas, &mut atlas);
        assert!(app.list_max_scroll > 0.0);
        // Tab through to the last visible row and confirm list_scroll moved down.
        for _ in 0..25 {
            app.handle_key(Key::Named(NamedKey::Tab), None, false);
        }
        assert!(
            app.list_scroll > 0.0,
            "Tab must scroll off-screen rows into view"
        );

        // In settings with empty key, Connect must not be a dead Tab stop.
        app.set_settings(true);
        app.key_id.clear();
        app.key.clear();
        assert!(!app.focus_order().contains(&Focus::Connect));
        app.key_id = "id".into();
        app.key = "secret".into();
        assert!(app.focus_order().contains(&Focus::Connect));
    }

    fn attach_fake_worker(app: &mut App) -> mpsc::Receiver<Command> {
        let (cmd_tx, cmd_rx) = mpsc::sync_channel(8);
        let (_ev_tx, ev_rx) = mpsc::sync_channel(8);
        app.worker = Some(worker::Handle {
            commands: Some(cmd_tx),
            events: ev_rx,
            cancel: Default::default(),
            progress: Default::default(),
            pending: Default::default(),
            finished: Default::default(),
        });
        cmd_rx
    }

    #[test]
    fn minimized_tick_advances_link_expiry_and_transient_timers_without_painting() {
        let mut app = test_app();
        app.smoke = false;
        let id = Uuid::new_v4();
        let now_wall = chrono::Utc::now().timestamp();
        let now_mono = Instant::now();
        app.links.insert(
            id,
            AvailableLink {
                link: Link {
                    url: "https://example.invalid/x".into(),
                    issued_at: now_wall - 10,
                    expires_at: now_wall + 90,
                },
                persistent: true,
                deadline: now_mono + Duration::from_secs(90),
            },
        );
        app.flashed = Some((HashSet::from([id]), now_mono));
        app.delete_armed = Some((id, now_mono));
        app.recompute_link_tick_at(now_mono, now_wall);
        let first_tick = app.next_link_tick.expect("live link schedules tick");

        // Advance past the first tick without painting (simulating 0x0 minimized window).
        assert!(app.tick_at(first_tick, now_wall + 30));
        assert!(app.flashed.is_none());
        assert!(app.delete_armed.is_none());
        let next = app
            .next_wakeup(first_tick)
            .expect("still-live link schedules future tick");
        assert!(next > first_tick, "next wakeup must be strictly in future");
        assert!(!app.redraw_due(first_tick), "must not spin after tick");

        // Advance past expiry without painting -> next_wakeup becomes None and redraw_due is false.
        let past_expiry = now_mono + Duration::from_secs(95);
        assert!(app.tick_at(past_expiry, now_wall + 95));
        assert!(app.next_link_tick.is_none());
        assert!(app.next_wakeup(past_expiry).is_none());
        assert!(!app.redraw_due(past_expiry));
        assert!(!app.tick_at(past_expiry, now_wall + 95));
    }

    #[test]
    fn held_delete_key_and_stale_arm_click_never_confirm_deletion() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut item = Item::prepare(file.path(), "b", "shared-tmp", 60).unwrap();
        item.state = State::Ready;
        item.version_id = Some("v1".into());
        let id = item.id;
        app.items.push(item);

        let mut canvas = Canvas::new(340, 480, 1.0);
        let mut atlas = FontAtlas::new();
        app.render_frame(&mut canvas, &mut atlas);

        let arm_rect = app
            .hits
            .iter()
            .find(|h| matches!(h.action, Some(Action::RowArmDelete(rid)) if rid == id))
            .expect("unarmed trash hit")
            .rect;

        // First click arms; second click on the stale RowArmDelete hit before repaint must NOT delete.
        let pt = Pos {
            x: arm_rect.center_x(),
            y: arm_rect.center_y(),
        };
        app.handle_click(pt, MouseButton::Left, &mut atlas, 1.0);
        assert!(app.delete_armed.is_some());
        app.handle_click(pt, MouseButton::Left, &mut atlas, 1.0);
        assert!(
            cmds.try_recv().is_err(),
            "stale arm hit must never confirm deletion"
        );

        // Held Delete key (repeat = true) on focused row must NOT confirm deletion.
        app.focus = Some(Focus::Row(id));
        app.handle_key(Key::Named(NamedKey::Delete), None, true);
        assert!(
            cmds.try_recv().is_err(),
            "key repeat must never confirm deletion"
        );

        // Accidental double-click / rapid confirm (< ARM_MIN) must NOT delete or disarm (O2-2).
        let armed_at = app.delete_armed.unwrap().1;
        app.row_confirm_delete_at(id, armed_at + Duration::from_millis(100));
        assert!(
            cmds.try_recv().is_err(),
            "rapid confirm within ARM_MIN must be ignored"
        );
        assert!(
            app.delete_armed.is_some(),
            "rapid confirm must leave row armed for deliberate click"
        );

        // Deliberate second non-repeat Delete key press after ARM_MIN DOES confirm deletion.
        app.delete_armed = Some((id, Instant::now() - Duration::from_millis(500)));
        app.handle_key(Key::Named(NamedKey::Delete), None, false);
        assert!(matches!(cmds.try_recv(), Ok(Command::Delete(rid)) if rid == id));

        // Reset and verify painted RowConfirmDelete hit confirms on mouse click after ARM_MIN.
        app.busy = false;
        app.delete_armed = Some((id, Instant::now() - Duration::from_millis(500)));
        app.render_frame(&mut canvas, &mut atlas);
        let confirm_rect = app
            .hits
            .iter()
            .find(|h| matches!(h.action, Some(Action::RowConfirmDelete(rid)) if rid == id))
            .expect("armed confirm hit")
            .rect;
        app.handle_click(
            Pos {
                x: confirm_rect.center_x(),
                y: confirm_rect.center_y(),
            },
            MouseButton::Left,
            &mut atlas,
            1.0,
        );
        assert!(matches!(cmds.try_recv(), Ok(Command::Delete(rid)) if rid == id));
    }

    #[test]
    fn view_switches_clear_focus_and_block_hidden_view_shortcuts() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut item = Item::prepare(file.path(), "b", "shared-tmp", 60).unwrap();
        item.state = State::Ready;
        item.version_id = Some("v1".into());
        let id = item.id;
        app.items.push(item);

        // Connection success closes settings and clears Focus::UseSaved so Enter does not reconnect.
        app.set_settings(true);
        app.focus = Some(Focus::UseSaved);
        app.handle(Event::Connection(Some(("b".into(), "bucket".into()))));
        assert!(!app.settings);
        assert!(app.focus.is_none());
        app.handle_key(Key::Named(NamedKey::Enter), None, false);
        assert!(cmds.try_recv().is_err());

        // Hidden main-view row shortcuts must not fire while settings are open.
        app.set_settings(true);
        app.focus = Some(Focus::Row(id));
        app.handle_key(Key::Named(NamedKey::Delete), None, false);
        assert!(app.delete_armed.is_none());
        app.handle_key(Key::Character("n".into()), None, false);
        assert!(cmds.try_recv().is_err());

        // Missing saved key dims/removes Focus::UseSaved from focus order (O2-4).
        app.handle(Event::SavedKey(false));
        assert!(!app.focus_order().contains(&Focus::UseSaved));
        app.handle(Event::SavedKey(true));
        assert!(app.focus_order().contains(&Focus::UseSaved));

        // Fatal error arriving while close modal is open keeps modal keyboard controls working (S2-4),
        // then blocks background keys once dismissed.
        app.set_settings(false);
        app.busy = true;
        app.request_close();
        assert!(app.close_confirmation);
        app.handle(Event::Fatal("storage failed".into()));
        assert!(app.handle_key(Key::Named(NamedKey::Tab), None, false));
        assert_eq!(app.focus, Some(Focus::CloseConfirm));
        assert!(app.handle_key(Key::Named(NamedKey::Escape), None, false));
        assert!(!app.close_confirmation);
        assert!(!app.handle_key(Key::Named(NamedKey::Tab), None, false));
    }

    #[test]
    fn settings_actions_stay_compact_at_default_size_and_pin_at_minimum_size() {
        let mut app = test_app();
        app.set_settings(true);
        app.key_id = "id".into();
        app.key = "secret".into();
        let mut atlas = FontAtlas::new();

        // Default 340x480: connect sits right below the form, not floating at the bottom.
        let mut wide = Canvas::new(340, 480, 1.0);
        app.render_frame(&mut wide, &mut atlas);
        let wide_btn = app
            .hits
            .iter()
            .find(|h| matches!(h.action, Some(Action::Connect)))
            .expect("connect button at 340x480")
            .rect;
        assert!(
            wide_btn.y < 320.0,
            "connect should sit right under form at 340x480, got y={}",
            wide_btn.y
        );

        // Minimum 280x300: connect stays visible above the footer without scrolling.
        let mut narrow = Canvas::new(280, 300, 1.0);
        app.render_frame(&mut narrow, &mut atlas);
        let narrow_btn = app
            .hits
            .iter()
            .find(|h| matches!(h.action, Some(Action::Connect)))
            .expect("connect button at 280x300")
            .rect;
        assert!(narrow_btn.bottom() <= 300.0 && narrow_btn.y > 0.0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unreachable_x11_display_does_not_force_x11_backend() {
        assert!(!probe_x11_display(std::ffi::OsStr::new(":99999")));
    }

    #[test]
    fn pending_sign_resumes_in_one_combined_command_and_stop_never_races_fresh_drops() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut uploaded = Item::prepare(file.path(), "b", "bucket", 60).unwrap();
        uploaded.state = State::Uploaded;
        uploaded.version_id = Some("v1".into());
        uploaded.pending_sign = true;
        let id1 = uploaded.id;
        app.items.push(uploaded);
        app.queue = paths(&["later.txt"]);

        let epoch = app.inbox.generation();
        app.handle(Event::BatchInterrupted {
            pause: true,
            epoch,
            ids: vec![id1],
        });
        assert!(
            app.paused,
            "systemic signing failure must pause waiting drops"
        );
        assert!(!app.advance(), "paused queue must not auto-drain");
        assert!(cmds.try_recv().is_err());

        // One drop-zone click resumes BOTH unsigned uploads and waiting files in ONE command (O2-1).
        app.resume_waiting();
        assert!(!app.paused);
        assert!(app.advance());
        assert!(matches!(
            cmds.try_recv(),
            Ok(Command::Upload { paths: p, resume, .. }) if p == paths(&["later.txt"]) && resume == vec![id1]
        ));

        // Outage pause followed by dropping more files also resumes old + new in ONE command (O2-1).
        app.busy = false;
        app.queue = paths(&["waiting.txt"]);
        let epoch2 = app.inbox.generation();
        app.handle(Event::BatchInterrupted {
            pause: true,
            epoch: epoch2,
            ids: vec![id1],
        });
        app.enqueue(fresh_intake(&app, &["added.txt"]));
        assert!(!app.paused);
        assert!(app.advance());
        assert!(matches!(
            cmds.try_recv(),
            Ok(Command::Upload { paths: p, resume, .. })
                if p == paths(&["waiting.txt", "added.txt"]) && resume == vec![id1]
        ));

        // Auth rejection mid-batch followed by reconnecting to the original bucket combines old +
        // waiting files in ONE command (S3-1, O2-1).
        app.busy = false;
        let epoch3 = app.inbox.generation();
        app.handle(Event::Requeue(paths(&["rest.txt"]), false, epoch3));
        app.handle(Event::BatchInterrupted {
            pause: false,
            epoch: epoch3,
            ids: vec![id1],
        });
        app.handle(Event::Connection(None));
        app.handle(Event::Connection(Some(("other-id".into(), "other".into()))));
        assert!(
            !app.advance(),
            "another bucket cannot consume held files or links"
        );
        assert!(cmds.try_recv().is_err());
        app.handle(Event::Connection(Some(("b".into(), "bucket".into()))));
        assert!(app.advance());
        assert!(matches!(
            cmds.try_recv(),
            Ok(Command::Upload { paths: p, resume, .. })
                if p == paths(&["rest.txt"]) && resume == vec![id1]
        ));

        // Connecting to a different bucket must not expose or consume bucket "b"'s pending_sign (S1-2).
        app.handle(Event::Busy(false));
        app.handle(Event::Connection(Some(("other-id".into(), "other".into()))));
        assert!(app.actionable_pending_sign_items().is_empty());

        // Busy settings `clear` hides the batch-link prompt immediately and queues DismissPendingSign
        // to flush once idle (O3-2, S3-2).
        app.handle(Event::Connection(Some(("b".into(), "bucket".into()))));
        app.busy = true;
        app.queue = paths(&["q.txt"]);
        app.clear_pending_work();
        assert!(app.queue.is_empty());
        assert!(app.actionable_pending_sign_items().is_empty());
        app.busy = false;
        app.message = "2 files uploaded.".into();
        app.copied = "Link copied.".into();
        assert!(app.advance());
        assert_eq!(app.message, "2 files uploaded.");
        assert_eq!(app.copied, "Link copied.");
        assert!(matches!(
            cmds.try_recv(),
            Ok(Command::DismissPendingSign(ids)) if ids == vec![id1]
        ));

        // Locked-keychain rows (`has_recoverable_key()`) must not be swept into batch signing (N3-1).
        app.items[0].pending_generation = Some(Uuid::new_v4());
        assert!(app.actionable_pending_sign_items().is_empty());

        // Stop + fresh drop in BOTH arrival orders must neither pause the fresh drop nor hijack
        // stopped pending_sign items (S2-2).
        for fresh_first in [true, false] {
            let mut app = test_app();
            let cmds = attach_fake_worker(&mut app);
            app.busy = true;
            let old_epoch = app.inbox.generation();
            app.stop();
            let mut stopped_item = Item::prepare(file.path(), "b", "bucket", 60).unwrap();
            stopped_item.state = State::Uploaded;
            stopped_item.version_id = Some("v1".into());
            stopped_item.pending_sign = true;
            let stopped_id = stopped_item.id;
            if fresh_first {
                app.enqueue(fresh_intake(&app, &["fresh.txt"]));
                app.handle(Event::Items(vec![stopped_item]));
                app.handle(Event::BatchInterrupted {
                    pause: true,
                    epoch: old_epoch,
                    ids: vec![stopped_id],
                });
                app.handle(Event::Busy(false));
            } else {
                app.handle(Event::Items(vec![stopped_item]));
                app.handle(Event::BatchInterrupted {
                    pause: true,
                    epoch: old_epoch,
                    ids: vec![stopped_id],
                });
                app.handle(Event::Busy(false));
                app.enqueue(fresh_intake(&app, &["fresh.txt"]));
            }
            assert!(
                !app.paused,
                "late Stop handback must never pause fresh drop"
            );
            assert!(app.advance());
            assert!(
                matches!(
                    cmds.try_recv(),
                    Ok(Command::Upload { paths: p, resume, .. }) if p == paths(&["fresh.txt"]) && resume.is_empty()
                ),
                "fresh drop uploads alone without hijacking stopped item {stopped_id}"
            );
            assert!(
                app.actionable_pending_sign_items() == vec![stopped_id],
                "an older stopped row remains available to Clear during a new batch"
            );
            app.handle(Event::Busy(false));
            assert_eq!(app.actionable_pending_sign_items(), vec![stopped_id]);

            // A later outage on the same bucket can resume its own file, but cannot include
            // the older file explicitly stopped by the user.
            let mut interrupted = app.items[0].clone();
            interrupted.id = Uuid::new_v4();
            let interrupted_id = interrupted.id;
            app.items.push(interrupted);
            app.handle(Event::BatchInterrupted {
                pause: true,
                epoch: app.inbox.generation(),
                ids: vec![interrupted_id],
            });
            app.enqueue(fresh_intake(&app, &["after-outage.txt"]));
            assert!(app.advance());
            assert!(matches!(cmds.try_recv(), Ok(Command::Upload { resume, .. })
                if resume == vec![interrupted_id]));
        }
    }

    #[test]
    fn drop_zone_keeps_a_browse_hit_when_files_are_held_for_another_bucket() {
        let mut app = test_app();
        app.wayland_session = true;
        app.held.push((
            PathBuf::from("old.txt"),
            ("original-id".into(), "original-bucket".into()),
        ));
        let mut atlas = FontAtlas::new();
        let mut canvas = Canvas::new(280, 300, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        let browse = app
            .hits
            .iter()
            .find(|hit| matches!(hit.action, Some(Action::DropClick)))
            .unwrap();
        assert!(
            browse
                .tooltip
                .as_deref()
                .unwrap()
                .starts_with("Click to choose files")
        );
    }

    #[test]
    fn recovery_controls_do_not_move_history_during_an_upload() {
        let mut app = test_app();
        app.paused = true;
        app.queue = paths(&["paused.txt"]);
        app.held
            .push(("elsewhere.txt".into(), ("other-id".into(), "other".into())));
        let mut atlas = FontAtlas::new();
        let mut canvas = Canvas::new(280, 300, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        let history_top = app.list_rect.y;
        assert!(app.waiting_action());

        app.busy = true;
        app.render_frame(&mut canvas, &mut atlas);
        assert!(!app.waiting_action());
        assert_eq!(app.list_rect.y, history_top);
    }

    #[test]
    fn offline_review_distinguishes_held_files_and_scrolls_with_keyboard_and_mouse() {
        let mut app = test_app();
        app.connected = None;
        app.connected_bucket_id = None;
        let origin = (
            "original-id".into(),
            "long-original-bucket-name-for-the-minimum-size-window".into(),
        );
        app.held = (0..20)
            .map(|i| (PathBuf::from(format!("report-{i}.pdf")), origin.clone()))
            .collect();
        assert_eq!(
            app.offline_waiting_detail(20),
            format!("connect to {}", origin.1)
        );
        app.queue = paths(&["unbound.txt"]);
        assert_eq!(
            app.offline_waiting_detail(app.waiting()),
            "20 held, 1 other waiting"
        );
        let mut atlas = FontAtlas::new();
        let mut canvas = Canvas::new(280, 300, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        assert!(app.focus_order().contains(&Focus::ReviewHeld));
        app.focus = Some(Focus::ReviewHeld);
        assert!(app.handle_key(Key::Named(NamedKey::Enter), None, false));
        app.render_frame(&mut canvas, &mut atlas);
        assert!(
            app.hits
                .iter()
                .any(|hit| matches!(hit.action, Some(Action::HeldPrimary))
                    && hit.tooltip.as_deref() == Some("Open connection settings"))
        );
        assert!(
            app.held_review
                .as_ref()
                .unwrap()
                .files
                .iter()
                .all(|(_, bucket)| bucket == &origin)
        );
        let scrollbar = |app: &App| {
            app.hits
                .iter()
                .find(|hit| matches!(hit.action, Some(Action::Scrollbar { .. })))
                .unwrap()
                .rect
        };
        let track = scrollbar(&app);
        let layout = app
            .held_review
            .as_ref()
            .unwrap()
            .layout
            .as_ref()
            .unwrap()
            .lines
            .as_ptr();
        assert!(app.handle_click(
            Pos {
                x: track.center_x(),
                y: track.bottom() - 1.0
            },
            MouseButton::Left,
            &mut atlas,
            1.0
        ));
        let review = app.held_review.as_ref().unwrap();
        assert_eq!(review.scroll, review.max_scroll);
        app.render_frame(&mut canvas, &mut atlas);
        assert_eq!(
            app.held_review
                .as_ref()
                .unwrap()
                .layout
                .as_ref()
                .unwrap()
                .lines
                .as_ptr(),
            layout
        );
        let track = scrollbar(&app);
        let grab = Pos {
            x: track.center_x(),
            y: track.bottom() - 8.0,
        };
        assert!(app.handle_click(grab, MouseButton::Left, &mut atlas, 1.0));
        assert!(app.handle_drag(
            Pos {
                x: grab.x,
                y: track.y
            },
            &mut atlas,
            1.0
        ));
        assert_eq!(app.held_review.as_ref().unwrap().scroll, 0.0);
        assert!(app.handle_key(Key::Named(NamedKey::PageDown), None, false));
        assert!(app.held_review.as_ref().unwrap().scroll > 0.0);
        canvas.resize(340, 300, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        let review = app.held_review.as_ref().unwrap();
        let resized = review.layout.as_ref().unwrap();
        assert_ne!(resized.lines.as_ptr(), layout);
        assert_eq!(resized.lines.last().unwrap().0, "report-19.pdf");
        assert!(app.handle_key(Key::Named(NamedKey::Escape), None, false));
        assert!(app.held_review.is_none());
        assert_eq!(app.held.len(), 20);
        app.open_held_review(None);
        assert!(app.handle_key(Key::Named(NamedKey::Tab), None, false));
        assert!(app.handle_key(Key::Named(NamedKey::Enter), None, false));
        assert!(app.settings && app.held_review.is_none());
        assert_eq!(app.held.len(), 20);
    }

    #[test]
    fn held_review_distinguishes_paths_with_missing_glyphs() {
        let mut app = test_app();
        let origin = ("a".into(), "original-bucket".into());
        app.held = paths(&[
            "甲.pdf",
            "乙.pdf",
            "[U+7532].pdf",
            "[甲.pdf",
            "scan [2].pdf",
            "/home/demo/xxxxxxxxxxxxxxxxxxdraft.pdf",
            "/home/demo/xxxxxxxxxxxxxxxxxx draft.pdf",
            "/home/some folder/with-a-long-name-file.pdf",
        ])
        .into_iter()
        .map(|path| (path, origin.clone()))
        .collect();
        app.open_held_review(app.connected_bucket());
        let mut atlas = FontAtlas::new();
        let mut canvas = Canvas::new(280, 300, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        let review = app.held_review.as_ref().unwrap();
        let layout = review.layout.as_ref().unwrap();
        for expected in [
            "[U+7532].pdf",
            "[U+4E59].pdf",
            "[U+005B]U+7532].pdf",
            "[[U+7532].pdf",
            "scan [2].pdf",
        ] {
            assert!(layout.lines.iter().any(|(line, _)| line == expected));
        }
        let wrapped: Vec<String> = layout
            .lines
            .split(|(line, _)| line.is_empty())
            .map(|entry| {
                entry
                    .iter()
                    .filter(|(_, is_origin)| !is_origin)
                    .map(|(line, _)| line.as_str())
                    .collect()
            })
            .collect();
        assert_eq!(wrapped[5], "/home/demo/xxxxxxxxxxxxxxxxxxdraft.pdf");
        assert_eq!(wrapped[6], "/home/demo/xxxxxxxxxxxxxxxxxx[U+0020]draft.pdf");
        assert_eq!(wrapped[7], "/home/some folder/with-a-long-name-file.pdf");

        let edge_width = atlas.measure_text("path[", FONT, 1.0) + 1.0;
        let rendered = |name, atlas: &mut FontAtlas| {
            wrap_review_path(Path::new(name), atlas, 1.0, edge_width).concat()
        };
        assert_eq!(rendered("path[ draft", &mut atlas), "path[[U+0020]draft");
        assert_eq!(
            rendered("path[U+0020]draft", &mut atlas),
            "path[U+005B]U+0020]draft"
        );
        assert_eq!(review.files, app.held);
    }

    #[test]
    fn history_and_skip_tooltips_distinguish_unsupported_file_names() {
        let mut app = test_app();
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut item = Item::prepare(file.path(), "b", "bucket", 60).unwrap();
        item.name = "[甲.pdf".into();
        let id = item.id;
        let mut literal = item.clone();
        literal.id = Uuid::new_v4();
        literal.name = "[U+7532].pdf".into();
        let literal_id = literal.id;
        app.items = vec![item, literal];
        app.note_skipped(&[format!("乙.pdf ({})", "description ".repeat(20))]);
        let mut atlas = FontAtlas::new();
        let mut canvas = Canvas::new(280, 300, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        for (item_id, name) in [(id, "[[U+7532].pdf"), (literal_id, "[U+005B]U+7532].pdf")] {
            let row = app
                .hits
                .iter()
                .find(
                    |hit| matches!(hit.action, Some(Action::RowClick(row_id)) if row_id == item_id),
                )
                .unwrap();
            assert!(row.tooltip.as_deref().unwrap().starts_with(name));
        }
        assert!(app.hits.iter().any(|hit| {
            hit.tooltip
                .as_deref()
                .is_some_and(|tip| tip.contains("Skipped [U+4E59].pdf"))
        }));
    }

    #[test]
    fn long_footer_detail_scrolls_to_the_last_failure_at_minimum_size() {
        let mut app = test_app();
        let mut atlas = FontAtlas::new();
        let mut canvas = Canvas::new(280, 300, 1.0);
        app.note_skipped(&[format!("{} (folder)", "甲".repeat(85))]);
        app.append(
            format!(
                "0 of 1 shared. {}: The source is no longer available.",
                "乙".repeat(85)
            ),
            true,
        );
        app.render_frame(&mut canvas, &mut atlas);
        let footer = app
            .hits
            .iter()
            .find(|hit| {
                hit.tooltip
                    .as_deref()
                    .is_some_and(|tip| tip.starts_with("Skipped"))
            })
            .unwrap()
            .rect;
        app.pointer = Some(Pos {
            x: footer.center_x(),
            y: footer.center_y(),
        });
        app.render_frame(&mut canvas, &mut atlas);
        app.tooltip_since = Instant::now() - TOOLTIP_DELAY - Duration::from_millis(10);
        app.render_frame(&mut canvas, &mut atlas);
        assert!(app.tooltip_shown && app.tooltip_last_start > 0);
        assert_eq!(app.tooltip_first_line, 0);
        assert!(app.handle_scroll(-1024.0));
        app.render_frame(&mut canvas, &mut atlas);
        assert_eq!(app.tooltip_first_line, app.tooltip_last_start);
        let tip = app.tooltip_key.as_deref().unwrap();
        let rows = atlas.wrap(tip, SMALL, canvas.scale, 256.0, 0).0;
        assert!(
            rows[app.tooltip_first_line..]
                .join(" ")
                .ends_with("The source is no longer available.")
        );
    }

    #[test]
    fn a_new_upload_reveals_progress_and_stop_without_reassigning_the_held_files() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let held = vec![(
            "held.txt".into(),
            ("original".into(), "original-bucket".into()),
        )];
        app.held = held.clone();
        let target = app.connected_bucket();
        app.open_held_review(target.clone());
        app.accept_drop("dropped.txt".into());
        assert!(app.held_review.is_none());
        assert_eq!(app.pending_drops, paths(&["dropped.txt"]));
        // A drop or a picker accepted before Review can also finish validation during it.
        app.pending_drops.clear();
        app.open_held_review(target);
        app.enqueue(fresh_intake(&app, &["chosen.txt"]));
        assert!(app.advance());
        assert!(
            matches!(cmds.try_recv(), Ok(Command::Upload { paths: sent, .. }) if sent == paths(&["chosen.txt"]))
        );
        let mut atlas = FontAtlas::new();
        let mut canvas = Canvas::new(280, 300, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        assert_eq!(app.hits_view, HitView::Main);
        assert!(
            app.hits
                .iter()
                .any(|hit| matches!(hit.action, Some(Action::Stop)))
        );
        assert_eq!(app.held, held);
    }

    #[test]
    fn reassignment_only_sends_the_shown_files_to_the_shown_bucket() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut pending = Item::prepare(file.path(), "b", "bucket", 60).unwrap();
        pending.state = State::Uploaded;
        pending.version_id = Some("v1".into());
        pending.pending_sign = true;
        let pending_id = pending.id;
        app.items.push(pending);
        let old_bucket = (
            "original-id".into(),
            "original-bucket-with-a-really-long-display-name".into(),
        );
        let shown = (PathBuf::from("shown.txt"), old_bucket.clone());
        app.held.push(shown.clone());
        let mut atlas = FontAtlas::new();
        let mut canvas = Canvas::new(280, 300, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        let action = app
            .hits
            .iter()
            .filter_map(|hit| hit.action.as_ref())
            .find(|action| matches!(action, Action::ReviewHeld(_)))
            .unwrap()
            .clone();
        assert!(
            app.hits
                .iter()
                .any(|hit| matches!(hit.action, Some(Action::ResumeWaiting)))
        );

        app.handle(Event::Connection(Some((
            "new-id".into(),
            "new-bucket".into(),
        ))));
        app.run_action(action.clone(), None, &mut atlas, 1.0);
        assert!(cmds.try_recv().is_err());
        assert_eq!(app.held.len(), 1);

        app.handle(Event::Connection(Some(("b".into(), "bucket".into()))));
        app.run_action(action.clone(), None, &mut atlas, 1.0);
        assert!(cmds.try_recv().is_err());
        assert_eq!(app.focus, Some(Focus::KeepHeld));
        app.render_frame(&mut canvas, &mut atlas);
        assert_eq!(app.hits_view, HitView::HeldReview);
        assert_eq!(app.held_review.as_ref().unwrap().files, vec![shown.clone()]);
        assert!(app.handle_key(Key::Named(NamedKey::Escape), None, false));
        assert_eq!(app.held.len(), 1);
        app.run_action(action, None, &mut atlas, 1.0);
        app.render_frame(&mut canvas, &mut atlas);
        app.held.push((PathBuf::from("late.txt"), old_bucket));
        assert!(app.handle_key(Key::Named(NamedKey::Tab), None, false));
        assert!(app.handle_key(Key::Named(NamedKey::Enter), None, false));
        assert!(
            matches!(cmds.try_recv(), Ok(Command::Upload { paths, resume, .. })
            if paths == vec![shown.0] && resume.is_empty())
        );
        assert_eq!(app.held.len(), 1);
        assert_eq!(app.actionable_pending_sign_items(), vec![pending_id]);
    }

    #[test]
    fn reassignment_reconciles_checks_accepted_before_send() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let target = app.connected_bucket().unwrap();
        let other_bucket = ("c".into(), "elsewhere".into());
        let selected = ("x.txt".into(), ("a".into(), "original".into()));
        app.held.push(selected.clone());

        let (check, release) = delayed_check();
        let (finished, done) = mpsc::channel();
        app.inbox.submit(
            paths(&["slow.txt", "x.txt"]),
            Some(target.clone()),
            check,
            move || finished.send(()).unwrap(),
        );
        let (other_check, other_release) = delayed_check();
        let (other_finished, other_done) = mpsc::channel();
        app.inbox.submit(
            paths(&["x.txt"]),
            Some(other_bucket.clone()),
            other_check,
            move || other_finished.send(()).unwrap(),
        );

        app.reassign_held(target.clone(), vec![selected]);
        assert!(
            matches!(cmds.try_recv(), Ok(Command::Upload { paths: sent, .. }) if sent == paths(&["x.txt"]))
        );
        release.send(()).unwrap();
        release.send(()).unwrap();
        other_release.send(()).unwrap();
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        other_done.recv_timeout(Duration::from_secs(5)).unwrap();
        app.after_events();
        app.handle(Event::Busy(false));
        assert!(app.advance());
        let Ok(Command::Upload { paths: sent, .. }) = cmds.try_recv() else {
            panic!("expected upload");
        };
        assert_eq!(sent, paths(&["slow.txt"]));
        assert_eq!(app.held, vec![("x.txt".into(), other_bucket)]);

        let (finished, done) = mpsc::channel();
        app.inbox.submit(
            paths(&["x.txt"]),
            Some(target),
            |_| Ok(()),
            move || finished.send(()).unwrap(),
        );
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        app.after_events();
        app.handle(Event::Busy(false));
        assert!(app.advance());
        assert!(
            matches!(cmds.try_recv(), Ok(Command::Upload { paths: sent, .. }) if sent == paths(&["x.txt"]))
        );
    }

    #[test]
    fn reassignment_consumes_matching_waiting_paths_for_the_destination() {
        let mut app = test_app();
        let target = app.connected_bucket().unwrap();
        let original = ("a".into(), "original".into());
        let elsewhere = ("c".into(), "elsewhere".into());
        let selected = vec![
            ("queued.txt".into(), original.clone()),
            ("held.txt".into(), original),
        ];
        let other_bucket_copy = ("held.txt".into(), elsewhere);
        app.queue = paths(&["queued.txt", "remaining-queued.txt"]);
        app.held = selected.clone();
        app.held.extend([
            ("held.txt".into(), target.clone()),
            ("remaining-held.txt".into(), target.clone()),
            other_bucket_copy.clone(),
        ]);
        app.paused = true;

        app.reassign_held(target.clone(), selected.clone());
        assert_eq!(app.queue, paths(&["queued.txt", "remaining-queued.txt"]));
        assert_eq!(app.held.len(), 5);

        let cmds = attach_fake_worker(&mut app);
        app.reassign_held(target, selected);
        assert!(
            matches!(cmds.try_recv(), Ok(Command::Upload { paths: sent, resume, .. })
            if sent == paths(&["queued.txt", "held.txt"]) && resume.is_empty())
        );

        app.handle(Event::Busy(false));
        app.resume_waiting();
        assert!(app.advance());
        let Ok(Command::Upload { paths: resumed, .. }) = cmds.try_recv() else {
            panic!("expected an upload for the remaining files");
        };
        assert_eq!(
            resumed,
            paths(&["remaining-held.txt", "remaining-queued.txt"])
        );
        assert_eq!(app.held, vec![other_bucket_copy]);
    }

    #[test]
    fn clear_can_dismiss_older_rows_without_claiming_active_signing_work() {
        for operation in ["retry", "new link", "batch"] {
            let mut app = test_app();
            let cmds = attach_fake_worker(&mut app);
            let file = tempfile::NamedTempFile::new().unwrap();
            let mut old = Item::prepare(file.path(), "b", "bucket", 60).unwrap();
            old.state = State::Uploaded;
            old.version_id = Some("v1".into());
            old.pending_sign = true;
            let old_id = old.id;
            let mut active = old.clone();
            active.id = Uuid::new_v4();
            let id = active.id;
            let command = match operation {
                "retry" => Command::Retry(id, 60),
                "new link" => Command::NewLink(id, 60),
                _ => Command::Upload {
                    paths: vec![file.path().into()],
                    resume: vec![],
                    minutes: 60,
                    epoch: app.inbox.generation(),
                },
            };
            assert!(app.send(command));
            assert!(cmds.try_recv().is_ok());
            if operation == "batch" {
                app.handle(Event::BatchFile(id));
            }
            app.handle(Event::Items(vec![old.clone(), active.clone()]));
            assert_eq!(app.actionable_pending_sign_items(), vec![old_id]);
            assert!(
                !app.waiting_action(),
                "a row operation cannot queue a second sign command"
            );
            app.clear_pending_work();
            assert_eq!(app.pending_dismiss, vec![old_id]);
            app.handle(Event::Busy(false));
            assert!(app.advance());
            assert!(
                matches!(cmds.try_recv(), Ok(Command::DismissPendingSign(ids)) if ids == vec![old_id])
            );
        }
    }

    #[test]
    fn queued_uploads_wait_for_the_original_bucket_after_a_switch() {
        for disconnect_first in [false, true] {
            let mut app = test_app();
            let cmds = attach_fake_worker(&mut app);
            app.busy = true;
            app.enqueue(fresh_intake(&app, &["queued.txt"]));
            if disconnect_first {
                app.handle(Event::Connection(None));
            }
            app.handle(Event::Connection(Some(("other-id".into(), "other".into()))));
            app.handle(Event::Busy(false));
            assert!(!app.advance());
            assert!(cmds.try_recv().is_err());
            let target = app.connected_bucket().unwrap();
            app.reassign_held(target, app.held.clone());
            assert!(
                matches!(cmds.try_recv(), Ok(Command::Upload { paths: p, .. })
                if p == paths(&["queued.txt"]))
            );
        }
    }

    #[test]
    fn intake_finishing_after_a_switch_keeps_its_original_bucket() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let (check, release) = delayed_check();
        let (finished, done) = mpsc::channel();
        let bucket = app.connected_bucket();
        app.inbox
            .submit(paths(&["slow.txt"]), bucket, check, move || {
                finished.send(()).unwrap()
            });
        app.handle(Event::Connection(None));
        app.handle(Event::Connection(Some(("other-id".into(), "other".into()))));
        release.send(()).unwrap();
        for intake in drain_one(&mut app.inbox, &done) {
            app.enqueue(intake);
        }
        assert!(!app.advance());
        assert!(cmds.try_recv().is_err());

        app.handle(Event::Connection(Some(("b".into(), "bucket".into()))));
        assert!(app.advance());
        assert!(
            matches!(cmds.try_recv(), Ok(Command::Upload { paths: p, .. })
            if p == paths(&["slow.txt"]))
        );
    }

    #[test]
    fn closing_flushes_a_busy_clear_before_dropping_worker_sender() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut item = Item::prepare(file.path(), "b", "bucket", 60).unwrap();
        item.state = State::Uploaded;
        item.version_id = Some("v1".into());
        item.pending_sign = true;
        let id = item.id;
        app.items.push(item);
        app.busy = true;
        app.clear_pending_work();
        assert_eq!(app.pending_dismiss, vec![id]);
        app.begin_close();
        assert!(matches!(cmds.try_recv(), Ok(Command::DismissPendingSign(ids)) if ids == vec![id]));
        assert!(matches!(
            cmds.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn resumed_batches_drop_deleted_links_and_links_from_finished_buckets() {
        let mut app = test_app();
        let file = tempfile::NamedTempFile::new().unwrap();
        let make_item = |bucket_id, bucket, state, pending_sign| {
            let mut item = Item::prepare(file.path(), bucket_id, bucket, 60).unwrap();
            item.state = state;
            item.pending_sign = pending_sign;
            item
        };
        let deleted = make_item("b", "bucket", State::Deleted, false);
        let old = make_item("b", "bucket", State::Ready, false);
        let mut resolved = make_item("b", "bucket", State::Uploaded, true);
        let other_link = make_item("other-id", "other", State::Ready, false);
        let other_pending = make_item("other-id", "other", State::Uploaded, true);
        let other_link_id = other_link.id;
        app.resume_now.push(resolved.id);
        app.resume_later.push(other_pending.id);
        app.resume_carry.extend([deleted.id, old.id, other_link_id]);
        app.carried.push(deleted.id);
        app.handle(Event::RemoveLink(deleted.id));
        assert!(app.carried.is_empty());
        assert_eq!(app.resume_carry, vec![old.id, other_link_id]);

        resolved.state = State::Ready;
        resolved.pending_sign = false;
        app.handle(Event::Items(vec![
            deleted,
            old,
            resolved,
            other_link,
            other_pending,
        ]));
        assert_eq!(app.resume_carry, vec![other_link_id]);
        app.carry_links_for_connected_bucket();
        assert!(app.carried.is_empty());
        app.handle(Event::Connection(Some(("other-id".into(), "other".into()))));
        app.carry_links_for_connected_bucket();
        assert_eq!(app.carried, vec![other_link_id]);
    }

    #[test]
    fn reconnect_copies_the_whole_resumed_batch_without_another_buckets_links() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        let clipboard = Arc::new(Mutex::new(None));
        app.clipboard = Box::new(FakeClipboard {
            fail_copy: false,
            last_text: clipboard.clone(),
            paste_text: None,
        });
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut first = Item::prepare(file.path(), "b", "bucket", 60).unwrap();
        first.state = State::Ready;
        let first_id = first.id;
        let mut second = Item::prepare(file.path(), "b", "bucket", 60).unwrap();
        second.state = State::Uploaded;
        second.version_id = Some("v2".into());
        second.pending_sign = true;
        let second_id = second.id;
        let other = Item::prepare(file.path(), "other-id", "other", 60).unwrap();
        let other_id = other.id;
        app.items = vec![first, second, other];
        let now = chrono::Utc::now().timestamp();
        let link = |name| Link {
            url: format!("https://example.invalid/{name}"),
            issued_at: now,
            expires_at: now + 3600,
        };
        app.handle(Event::Link(other_id, link("other"), true));
        app.resume_carry.push(other_id);
        app.busy = true;
        app.copy_after = true;
        app.handle(Event::Link(first_id, link("first"), true));
        app.handle(Event::BatchInterrupted {
            pause: false,
            epoch: app.inbox.generation(),
            ids: vec![second_id],
        });
        app.handle(Event::Connection(None));
        app.handle(Event::Busy(false));
        app.handle(Event::Connection(Some(("b".into(), "bucket".into()))));
        assert!(app.advance());
        assert!(matches!(cmds.try_recv(), Ok(Command::SignBatch { ids, .. })
            if ids == vec![second_id]));
        *clipboard.lock().unwrap() = Some(("user text".into(), false));
        app.handle(Event::BatchInterrupted {
            pause: false,
            epoch: app.inbox.generation(),
            ids: vec![second_id],
        });
        app.handle(Event::Connection(None));
        app.handle(Event::Busy(false));
        assert_eq!(
            clipboard
                .lock()
                .unwrap()
                .as_ref()
                .map(|(text, _)| text.as_str()),
            Some("user text")
        );
        assert!(app.copied.is_empty());
        let mut dismissed = Item::prepare(file.path(), "clear-id", "clear-bucket", 60).unwrap();
        dismissed.state = State::Uploaded;
        dismissed.version_id = Some("v3".into());
        dismissed.pending_sign = true;
        let dismissed_id = dismissed.id;
        app.items.push(dismissed);
        app.handle(Event::Connection(Some((
            "clear-id".into(),
            "clear-bucket".into(),
        ))));
        app.clear_pending_work();
        assert!(
            matches!(cmds.try_recv(), Ok(Command::DismissPendingSign(ids))
            if ids == vec![dismissed_id])
        );
        app.handle(Event::Busy(false));
        app.handle(Event::Connection(Some(("b".into(), "bucket".into()))));
        assert!(app.advance());
        assert!(matches!(cmds.try_recv(), Ok(Command::SignBatch { ids, .. })
            if ids == vec![second_id]));
        app.handle(Event::Link(second_id, link("second"), true));
        app.handle(Event::Busy(false));
        assert_eq!(
            clipboard
                .lock()
                .unwrap()
                .as_ref()
                .map(|(text, _)| text.as_str()),
            Some("https://example.invalid/first\nhttps://example.invalid/second")
        );
    }

    #[test]
    fn startup_restore_before_auto_connect_shows_connecting_not_offline() {
        // O3-1: freshly launched non-smoke app with worker restoring history must show
        // "connecting…" in the header tooltip/label instead of flashing red "offline".
        let mut app = App::create(Err("test".into()), false, Arc::new(|| {}));
        app.fatal = None;
        app.busy = true;
        app.auto_connect = true;
        app.connected = None;
        let mut canvas = Canvas::new(340, 480, 1.0);
        let mut atlas = FontAtlas::new();
        app.render_frame(&mut canvas, &mut atlas);
        assert!(
            app.hits
                .iter()
                .any(|h| h.tooltip.as_deref() == Some("connecting…")),
            "header must render connecting… during startup restore before auto-connect"
        );
    }

    #[test]
    fn activating_recoverable_keychain_row_retries_lookup_even_offline() {
        let mut app = test_app();
        let cmds = attach_fake_worker(&mut app);
        app.connected = None;
        app.connected_bucket_id = None;
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut item = Item::prepare(file.path(), "b", "shared-tmp", 60).unwrap();
        item.state = State::Uploaded;
        item.version_id = Some("v1".into());
        item.pending_generation = Some(Uuid::new_v4());
        let id = item.id;
        app.items.push(item.clone());
        // Trash is allowed (not stuck in Signing) when connected, and activate sends RecoverLink.
        app.activate(&item);
        assert!(
            !app.settings,
            "keychain lookup does not require B2 settings"
        );
        assert!(app.recovering_key, "header must show keychain check (S2-5)");
        assert!(!app.connecting, "offline keychain lookup is not connecting");
        assert!(matches!(cmds.try_recv(), Ok(Command::RecoverLink(rid)) if rid == id));
        app.handle(Event::Busy(false));
        assert!(!app.recovering_key);
    }
}
