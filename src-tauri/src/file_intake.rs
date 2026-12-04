//! Files handed to Handy from outside the app with `--transcribe <PATH>...`,
//! such as from a file manager's context menu. Each one goes through
//! [`TranscriptionJobManager::transcribe_file`], the path behind History's
//! "Transcribe File" button, so it lands in History the same way.
//!
//! Paths arrive in the single-instance callback, which has to return at once
//! so the file manager never waits, or at cold start before the app is fully
//! up. Both only queue them here. One worker decodes them in turn: a file is
//! decoded whole into memory, so decoding a 20-file selection in parallel
//! could hold gigabytes.
//!
//! Files that arrive without a [`BATCH_GAP`] between them form a batch, and
//! the ones that can't be read share one notice. Explorer launches Handy once
//! per selected file, so a selection arrives as a burst of separate hand-offs.

use crate::managers::transcription_jobs::TranscriptionJobManager;
use crate::notices::{self, Notice, NoticeCode, NoticeSource};
use log::{info, warn};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;
use tauri::{AppHandle, Manager, Url};

/// How long the worker waits for more files before it ends a batch.
const BATCH_GAP: Duration = Duration::from_secs(3);

/// Managed before the app is built, so a hand-off is never lost; the worker
/// starts in [`start`] once the managers it needs exist.
pub struct FileIntake {
    sender: Sender<PathBuf>,
    receiver: Mutex<Option<Receiver<PathBuf>>>,
    /// Files sent but not yet queued in History.
    pending: Arc<AtomicUsize>,
}

impl FileIntake {
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        Self {
            sender,
            receiver: Mutex::new(Some(receiver)),
            pending: Arc::new(AtomicUsize::new(0)),
        }
    }
}

/// Starts the worker. Call once the History and transcription managers are
/// managed.
pub fn start(app: &AppHandle) {
    let intake = app.state::<FileIntake>();
    let Some(receiver) = intake
        .receiver
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
    else {
        return;
    };
    let pending = Arc::clone(&intake.pending);
    let app = app.clone();
    if let Err(e) = thread::Builder::new()
        .name("file-intake".into())
        .spawn(move || run(&app, &receiver, &pending))
    {
        log::error!("Failed to start the file intake thread: {e}");
    }
}

/// Queues `--transcribe` arguments. `cwd` is where they were given, for
/// relative paths. Returns at once.
pub fn submit(app: &AppHandle, args: &[PathBuf], cwd: Option<&Path>) {
    let Some(intake) = app.try_state::<FileIntake>() else {
        warn!("File intake isn't managed; dropping {} file(s)", args.len());
        return;
    };
    for arg in args {
        let path = resolve(arg, cwd);
        info!("Received file to transcribe: {}", path.display());
        intake.pending.fetch_add(1, Ordering::AcqRel);
        if intake.sender.send(path).is_err() {
            intake.pending.fetch_sub(1, Ordering::AcqRel);
            warn!("File intake thread is gone; dropping a file");
        }
    }
    crate::tray::refresh_tray_icon(app);
}

/// Whether files are waiting to be decoded and queued.
pub fn busy(app: &AppHandle) -> bool {
    app.try_state::<FileIntake>()
        .is_some_and(|intake| intake.pending.load(Ordering::Acquire) > 0)
}

fn run(app: &AppHandle, receiver: &Receiver<PathBuf>, pending: &AtomicUsize) {
    while let Ok(first) = receiver.recv() {
        let mut failed: Vec<String> = Vec::new();
        let mut next = Some(first);
        while let Some(path) = next {
            let jobs = app.state::<Arc<TranscriptionJobManager>>();
            if let Err(e) = jobs.transcribe_file(path.clone()) {
                warn!("Couldn't queue {} for transcription: {e}", path.display());
                failed.push(display_name(&path));
                let detail = match failed.as_slice() {
                    [name] => format!("{name}: {e}"),
                    names => names.join(", "),
                };
                notices::raise(
                    app,
                    Notice::new(NoticeCode::FileUnreadable, NoticeSource::Import)
                        .with_detail(detail),
                );
            }
            // After transcribe_file, so a queued job already holds the tray's
            // busy icon and it doesn't flicker.
            if pending.fetch_sub(1, Ordering::AcqRel) == 1 {
                crate::tray::refresh_tray_icon(app);
            }
            next = match receiver.recv_timeout(BATCH_GAP) {
                Ok(path) => Some(path),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return,
            };
        }
        if failed.is_empty() {
            notices::clear(app, NoticeSource::Import);
        }
    }
}

fn display_name(path: &Path) -> String {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.display().to_string())
}

/// Turns a `file://` URI (some Linux file managers pass them) into a path, and
/// a relative path into one under `cwd`.
fn resolve(arg: &Path, cwd: Option<&Path>) -> PathBuf {
    if let Some(uri) = arg.to_str().filter(|s| {
        s.get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("file://"))
    }) {
        match Url::parse(uri).map(|url| url.to_file_path()) {
            Ok(Ok(path)) => return path,
            _ => warn!("Not a local file URI: {uri}"),
        }
    }
    match cwd {
        Some(cwd) if arg.is_relative() => cwd.join(arg),
        _ => arg.to_path_buf(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_absolute_paths() {
        let abs = std::env::temp_dir().join("a b.mp3");
        assert_eq!(resolve(&abs, Some(Path::new("elsewhere"))), abs);
    }

    #[test]
    fn joins_relative_paths_to_cwd() {
        let cwd = std::env::temp_dir();
        assert_eq!(
            resolve(Path::new("clip.mp4"), Some(&cwd)),
            cwd.join("clip.mp4")
        );
        assert_eq!(
            resolve(Path::new("clip.mp4"), None),
            PathBuf::from("clip.mp4")
        );
    }

    #[cfg(unix)]
    #[test]
    fn decodes_file_uris() {
        assert_eq!(
            resolve(Path::new("file:///tmp/My%20Talk%20%C3%A9.webm"), None),
            PathBuf::from("/tmp/My Talk é.webm")
        );
        assert_eq!(
            resolve(Path::new("FILE://localhost/tmp/a.mp3"), None),
            PathBuf::from("/tmp/a.mp3")
        );
    }

    #[cfg(windows)]
    #[test]
    fn decodes_file_uris() {
        assert_eq!(
            resolve(Path::new("file:///C:/Users/me/My%20Talk.mp3"), None),
            PathBuf::from(r"C:\Users\me\My Talk.mp3")
        );
    }

    // On Windows a host maps to a UNC path, which is fine to pass on.
    #[cfg(unix)]
    #[test]
    fn leaves_remote_uris_alone() {
        let remote = Path::new("file://server.example/share/a.mp3");
        assert_eq!(resolve(remote, None), remote);
    }
}
