//! Hands `--open` files to a running window instead of starting another one.
//!
//! The first window listens on a local socket in an owner-only directory of the
//! temp dir, so nothing is reachable over a network and other users cannot
//! connect. A second `pixelcraft --open` sends one line of JSON and exits with
//! status 0 once the window answers `ok`. A socket left behind by a process
//! that died refuses connections and is replaced.
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Comfortably above the longest command line, and far below anything harmful.
#[cfg(any(test, any(target_os = "linux", target_os = "macos")))]
const MAX_FRAME_BYTES: usize = 4_000_000;

/// Files for a running window, each bound for a tab of its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Request {
    /// Absolute, so they mean the same in a window with another working directory.
    pub(super) paths: Vec<PathBuf>,
    /// `--play`: start playback once every file has loaded.
    #[serde(default)]
    pub(super) play: bool,
}

/// The wire format travels with the transport that uses it, the local socket.
/// Its tests need neither and run everywhere.
#[cfg(any(test, any(target_os = "linux", target_os = "macos")))]
impl Request {
    /// Resolves relative paths against `cwd`, the caller's working directory.
    pub(super) fn new(paths: &[PathBuf], play: bool, cwd: &std::path::Path) -> Self {
        Self {
            paths: paths
                .iter()
                .map(|path| {
                    if path.is_absolute() {
                        path.clone()
                    } else {
                        cwd.join(path)
                    }
                })
                .collect(),
            play,
        }
    }

    /// One JSON line, small enough for the handshake.
    fn frame(&self) -> Result<String, String> {
        let frame = serde_json::to_string(self)
            .map_err(|e| format!("the file list could not be encoded: {e}"))?;
        if frame.len() > MAX_FRAME_BYTES {
            return Err(format!(
                "the file list is {} bytes; a hand-off allows {MAX_FRAME_BYTES}",
                frame.len()
            ));
        }
        Ok(frame)
    }

    /// Reads back a frame. Declines anything that names no file.
    fn parse(frame: &str) -> Result<Self, String> {
        let request: Self =
            serde_json::from_str(frame).map_err(|e| format!("the file list is not valid: {e}"))?;
        if request.paths.is_empty() {
            return Err("the file list names no file".into());
        }
        Ok(request)
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod local {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{Receiver, Sender};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use std::{io::Read, io::Write};

    use eframe::egui;

    use super::{MAX_FRAME_BYTES, Request};

    /// How long each side waits for the other's line.
    const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
    /// The accept loop sleeps this long between looks, so it notices a closed window.
    const ACCEPT_POLL: Duration = Duration::from_millis(50);

    /// The running window's end of the hand-off. It stops taking files when dropped.
    pub(crate) struct Listener {
        path: PathBuf,
        stop: Arc<AtomicBool>,
        /// Set once the editor exists, so an arriving file list repaints it.
        wake: Arc<Mutex<Option<egui::Context>>>,
    }

    impl Listener {
        /// Serves this user's running window. `Ok(None)` while another window
        /// already takes files; `Err` when the socket cannot be prepared.
        pub(crate) fn listen() -> Result<Option<(Self, Receiver<Request>)>, String> {
            listen_at(&endpoint()?)
        }

        /// Repaints the editor when files arrive.
        pub(crate) fn set_wake(&self, ctx: egui::Context) {
            *self.wake.lock().unwrap() = Some(ctx);
        }
    }

    impl Drop for Listener {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            let _ = std::fs::remove_file(&self.path);
        }
    }

    /// Serves `socket`. The running window uses `endpoint`; tests choose their own.
    pub(crate) fn listen_at(
        socket: &Path,
    ) -> Result<Option<(Listener, Receiver<Request>)>, String> {
        let Some(listener) = bind(socket)? else {
            return Ok(None);
        };
        let _ = listener.set_nonblocking(true);
        let (send, requests) = std::sync::mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let wake = Arc::new(Mutex::new(None));
        let thread_wake = wake.clone();
        let thread = std::thread::Builder::new()
            .name("open-handoff".into())
            .spawn(move || {
                while !stopped.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => serve(stream, &send, &thread_wake),
                        // Looked at again shortly, whatever became of the socket.
                        Err(_) => std::thread::sleep(ACCEPT_POLL),
                    }
                }
            });
        if let Err(e) = thread {
            let _ = std::fs::remove_file(socket);
            return Err(format!("files could not be listened for: {e}"));
        }
        Ok(Some((
            Listener {
                path: socket.to_path_buf(),
                stop,
                wake,
            },
            requests,
        )))
    }

    /// Hands the files to this user's running window. `true` once it takes them.
    pub(crate) fn send(paths: &[PathBuf], play: bool) -> bool {
        let handoff = std::env::current_dir()
            .map(|cwd| Request::new(paths, play, &cwd))
            .map_err(|e| format!("the working directory could not be found: {e}"))
            .and_then(|request| endpoint().map(|socket| (socket, request)));
        match handoff {
            Ok((socket, request)) => deliver(&socket, &request),
            Err(reason) => {
                eprintln!("PixelCraft will open a new window: {reason}");
                false
            }
        }
    }

    /// Sends one frame to `socket`. `false`, quietly, when no window listens.
    pub(crate) fn deliver(socket: &Path, request: &Request) -> bool {
        let mut stream = match UnixStream::connect(socket) {
            Ok(stream) => stream,
            // Nothing answers: no window runs, or its process died and left the socket.
            Err(e) if is_vacant(&e) => return false,
            Err(e) => {
                eprintln!(
                    "PixelCraft will open a new window; the running one could not be reached: {e}"
                );
                return false;
            }
        };
        match confirm(&mut stream, request) {
            Ok(()) => true,
            Err(reason) => {
                eprintln!(
                    "PixelCraft will open a new window; the running one did not take the files: {reason}"
                );
                false
            }
        }
    }

    fn confirm(stream: &mut UnixStream, request: &Request) -> Result<(), String> {
        let frame = request.frame()?;
        let prepare =
            |e: std::io::Error| format!("the window connection could not be prepared: {e}");
        stream
            .set_write_timeout(Some(HANDSHAKE_TIMEOUT))
            .map_err(prepare)?;
        stream
            .set_read_timeout(Some(HANDSHAKE_TIMEOUT))
            .map_err(prepare)?;
        stream
            .write_all(format!("{frame}\n").as_bytes())
            .map_err(|e| format!("the file list could not be sent: {e}"))?;
        match read_frame(stream)?.as_str() {
            "ok" => Ok(()),
            reply => Err(format!("it answered {reply:?}")),
        }
    }

    /// This user's socket, in an owner-only directory of the temp dir.
    fn endpoint() -> Result<PathBuf, String> {
        let directory = std::env::temp_dir().join(format!("pixelcraft-{}", user_id()));
        private_directory(&directory)
            .map_err(|e| format!("{} could not be prepared: {e}", directory.display()))?;
        Ok(directory.join("open.sock"))
    }

    fn user_id() -> libc::uid_t {
        // SAFETY: geteuid reads a process attribute and has no preconditions.
        unsafe { libc::geteuid() }
    }

    /// Creates `directory` for this user alone, or accepts it when it already is.
    fn private_directory(directory: &Path) -> std::io::Result<()> {
        const OWNER_ONLY: u32 = 0o700;
        match std::fs::DirBuilder::new()
            .mode(OWNER_ONLY)
            .create(directory)
        {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e),
            Err(_) => {}
        }
        let metadata = std::fs::symlink_metadata(directory)?;
        // Another user's directory must never carry this user's file names.
        if !metadata.is_dir() || metadata.uid() != user_id() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "not a directory this user owns",
            ));
        }
        if metadata.mode() & 0o777 != OWNER_ONLY {
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(OWNER_ONLY))?;
        }
        Ok(())
    }

    /// Binds `socket`, taking over one left behind by a process that died.
    /// `Ok(None)` while a live window already owns it.
    fn bind(socket: &Path) -> Result<Option<UnixListener>, String> {
        let unusable = |e: &std::io::Error| format!("{} could not be used: {e}", socket.display());
        match UnixListener::bind(socket) {
            Ok(listener) => Ok(Some(listener)),
            Err(e) if e.kind() != std::io::ErrorKind::AddrInUse => Err(unusable(&e)),
            // Taken: by a live window, or by a dead process's socket.
            Err(_) => match UnixStream::connect(socket) {
                Ok(_) => Ok(None),
                Err(e) if is_vacant(&e) => {
                    let _ = std::fs::remove_file(socket);
                    UnixListener::bind(socket)
                        .map(Some)
                        .map_err(|e| unusable(&e))
                }
                Err(e) => Err(format!("{} is taken: {e}", socket.display())),
            },
        }
    }

    /// Nothing answers at the socket: no file is there, or a socket whose
    /// process died refuses the connection. A file, a directory or a live
    /// socket of another kind reports a different error and is left alone.
    fn is_vacant(error: &std::io::Error) -> bool {
        matches!(
            error.kind(),
            std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
        )
    }

    /// Reads one file list, queues it for the editor and answers the caller.
    fn serve(mut stream: UnixStream, send: &Sender<Request>, wake: &Mutex<Option<egui::Context>>) {
        let _ = stream.set_nonblocking(false);
        let _ = stream.set_read_timeout(Some(HANDSHAKE_TIMEOUT));
        let _ = stream.set_write_timeout(Some(HANDSHAKE_TIMEOUT));
        let reply = match read_frame(&mut stream).and_then(|frame| {
            Request::parse(&frame).and_then(|request| {
                send.send(request)
                    .map_err(|_| "PixelCraft is closing".to_string())
            })
        }) {
            Ok(()) => {
                if let Some(ctx) = wake.lock().unwrap().as_ref() {
                    ctx.request_repaint();
                }
                "ok\n".into()
            }
            Err(reason) => {
                eprintln!("PixelCraft declined a file hand-off: {reason}");
                format!("error: {reason}\n")
            }
        };
        let _ = stream.write_all(reply.as_bytes());
        let _ = stream.shutdown(std::net::Shutdown::Write);
    }

    /// One newline-ended text frame, or an error naming why it was not read.
    fn read_frame(stream: &mut impl Read) -> Result<String, String> {
        let mut frame = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let read = match stream.read(&mut chunk) {
                Ok(read) => read,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    return Err("the other side did not answer in time".into());
                }
                Err(e) => return Err(format!("the connection failed: {e}")),
            };
            if read == 0 {
                break;
            }
            let end = chunk[..read]
                .iter()
                .position(|&byte| byte == b'\n')
                .map_or(read, |at| at + 1);
            frame.extend_from_slice(&chunk[..end]);
            if frame.len() > MAX_FRAME_BYTES {
                return Err("the file list is too large".into());
            }
            if frame.last() == Some(&b'\n') {
                break;
            }
        }
        if frame.last() == Some(&b'\n') {
            frame.pop();
        }
        String::from_utf8(frame).map_err(|_| "the file list is not UTF-8".into())
    }

    #[cfg(test)]
    mod tests {
        use std::io::ErrorKind;
        use std::os::unix::fs::FileTypeExt;

        use super::*;

        /// A path of this test's own. Tests share a process, so nothing is shared.
        fn scratch(name: &str) -> PathBuf {
            std::env::temp_dir().join(format!("pc-handoff-{}-{name}", std::process::id()))
        }

        /// A socket path of this test's own.
        fn socket(name: &str) -> PathBuf {
            let path = scratch(name).with_extension("sock");
            let _ = std::fs::remove_file(&path);
            path
        }

        fn request(names: &[&str]) -> Request {
            let paths = names.iter().map(PathBuf::from).collect::<Vec<_>>();
            Request::new(&paths, false, Path::new("/caller"))
        }

        /// Serves `socket`, certain that no other window holds it.
        fn serving(socket: &Path) -> (Listener, Receiver<Request>) {
            listen_at(socket)
                .unwrap()
                .expect("another window holds the socket")
        }

        /// Waits for the accept thread to hand over one file list.
        fn received(requests: &Receiver<Request>) -> Request {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                match requests.try_recv() {
                    Ok(request) => return request,
                    Err(std::sync::mpsc::TryRecvError::Empty) => {
                        assert!(std::time::Instant::now() < deadline, "no file list arrived");
                    }
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        panic!("the listener stopped early")
                    }
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        #[test]
        fn stale_socket_from_a_dead_process_is_replaced() {
            let socket = socket("stale");
            // A process that died unlinks nothing: its socket file stays and nothing answers.
            drop(UnixListener::bind(&socket).unwrap());
            assert!(
                std::fs::symlink_metadata(&socket)
                    .unwrap()
                    .file_type()
                    .is_socket()
            );
            // It takes no files, so that launch opens a window of its own.
            assert!(!deliver(&socket, &request(&["a.pixel"])));
            // The next window takes the stale socket over.
            let (listener, requests) = serving(&socket);
            assert!(deliver(&socket, &request(&["a.pixel", "b/b.png"])));
            assert_eq!(received(&requests), request(&["a.pixel", "b/b.png"]));
            drop(listener);
            assert!(!socket.exists());
            assert!(!deliver(&socket, &request(&["a.pixel"])));
        }

        #[test]
        fn a_live_window_keeps_its_socket() {
            let socket = socket("live");
            let (window, requests) = serving(&socket);
            // A later launch must neither take the socket over nor remove it.
            assert!(matches!(listen_at(&socket), Ok(None)));
            assert!(socket.exists());
            assert!(deliver(&socket, &request(&["a.pixel"])));
            assert_eq!(received(&requests), request(&["a.pixel"]));
            drop(window);
        }

        #[test]
        fn anything_else_at_the_socket_path_is_left_alone() {
            let file = scratch("occupied-file");
            std::fs::write(&file, "not a socket").unwrap();
            assert!(listen_at(&file).is_err());
            assert_eq!(std::fs::read_to_string(&file).unwrap(), "not a socket");
            let directory = scratch("occupied-dir");
            std::fs::create_dir(&directory).unwrap();
            assert!(listen_at(&directory).is_err());
            assert!(directory.is_dir());
            std::fs::remove_file(file).unwrap();
            std::fs::remove_dir(directory).unwrap();
        }

        #[test]
        fn only_a_socket_nobody_answers_counts_as_vacant() {
            // A dead process's socket refuses; a file removed meanwhile is gone.
            for vacant in [ErrorKind::ConnectionRefused, ErrorKind::NotFound] {
                assert!(is_vacant(&std::io::Error::new(vacant, "probe")));
            }
            // Anything else is answering, or is not a socket: not ours to replace.
            for taken in [
                ErrorKind::NotConnected,
                ErrorKind::PermissionDenied,
                ErrorKind::TimedOut,
                ErrorKind::InvalidData,
            ] {
                assert!(!is_vacant(&std::io::Error::new(taken, "probe")));
            }
        }

        #[test]
        fn frames_the_editor_cannot_use_are_declined() {
            let socket = socket("declined");
            let (listener, requests) = serving(&socket);
            for frame in [
                "",
                "not json\n",
                "{\"play\":true}\n",
                "{\"paths\":[],\"play\":true}\n",
            ] {
                let mut stream = UnixStream::connect(&socket).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                stream.write_all(frame.as_bytes()).unwrap();
                stream.shutdown(std::net::Shutdown::Write).unwrap();
                let reply = read_frame(&mut stream).unwrap();
                assert!(reply.starts_with("error"), "{frame:?} was taken");
            }
            assert!(matches!(
                requests.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ));
            drop(listener);
        }

        #[test]
        fn an_accepted_file_list_wakes_the_editor() {
            let socket = socket("wake");
            let (listener, requests) = serving(&socket);
            let ctx = egui::Context::default();
            // How eframe learns that a sleeping UI thread should run.
            let woken = Arc::new(AtomicBool::new(false));
            let signal = woken.clone();
            ctx.set_request_repaint_callback(move |_| signal.store(true, Ordering::Relaxed));
            listener.set_wake(ctx.clone());
            // A frame the editor cannot use does not disturb it.
            let mut stream = UnixStream::connect(&socket).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream.write_all(b"not json\n").unwrap();
            assert!(read_frame(&mut stream).unwrap().starts_with("error"));
            assert!(!woken.load(Ordering::Relaxed));
            // An idle editor would not look at the queue until it is asked to.
            assert!(deliver(&socket, &request(&["a.pixel"])));
            assert_eq!(received(&requests), request(&["a.pixel"]));
            // The repaint is requested right after the queue is fed.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while !woken.load(Ordering::Relaxed) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the editor was not woken"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(listener);
        }

        #[test]
        fn the_socket_directory_is_private_to_this_user() {
            let directory = scratch("private");
            let _ = std::fs::remove_dir_all(&directory);
            private_directory(&directory).unwrap();
            assert_eq!(std::fs::metadata(&directory).unwrap().mode() & 0o777, 0o700);
            // Found again on the next launch.
            private_directory(&directory).unwrap();
            // Loosened by something else: tightened again.
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o755)).unwrap();
            private_directory(&directory).unwrap();
            assert_eq!(std::fs::metadata(&directory).unwrap().mode() & 0o777, 0o700);
            // Not a directory of this user's own.
            let file = scratch("private-file");
            std::fs::write(&file, "x").unwrap();
            assert!(private_directory(&file).is_err());
            let link = scratch("private-link");
            std::os::unix::fs::symlink(&directory, &link).unwrap();
            assert!(private_directory(&link).is_err());
            std::fs::remove_dir_all(&directory).unwrap();
            std::fs::remove_file(file).unwrap();
            std::fs::remove_file(link).unwrap();
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod unavailable {
    use std::path::PathBuf;
    use std::sync::mpsc::Receiver;

    use eframe::egui;

    use super::Request;

    /// Where local sockets are unavailable no window takes files, so every
    /// launch opens a window of its own.
    pub(crate) struct Listener;

    impl Listener {
        pub(crate) fn listen() -> Result<Option<(Self, Receiver<Request>)>, String> {
            Ok(None)
        }

        pub(crate) fn set_wake(&self, _ctx: egui::Context) {}
    }

    pub(crate) fn send(_paths: &[PathBuf], _play: bool) -> bool {
        false
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) use local::{Listener, send};
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
pub(super) use local::{deliver, listen_at};
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) use unavailable::{Listener, send};

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn request(paths: &[&str], play: bool) -> Request {
        let paths = paths.iter().map(PathBuf::from).collect::<Vec<_>>();
        Request::new(&paths, play, Path::new("/caller/project"))
    }

    #[test]
    fn a_frame_carries_every_path_and_the_play_flag() {
        let paths = [
            "hero.pixel",
            "with space/enemy.aseprite",
            "quote\"name.png",
            "back\\slash.gif",
            "new\nline.png",
            "tab\tname.webp",
            "emoji-🎨.ora",
            "nonbreaking\u{a0}name.tmj",
            "../sibling/sheet.png",
        ];
        for play in [false, true] {
            let request = request(&paths, play);
            assert_eq!(Request::parse(&request.frame().unwrap()).unwrap(), request);
        }
    }

    #[test]
    fn relative_paths_resolve_against_the_callers_directory() {
        let cwd = std::env::temp_dir();
        let absolute = if cfg!(windows) {
            PathBuf::from(r"C:\art\hero.pixel")
        } else {
            PathBuf::from("/art/hero.pixel")
        };
        assert_eq!(
            Request::new(
                &[
                    PathBuf::from("hero.pixel"),
                    PathBuf::from("../enemy/sheet.png"),
                    absolute.clone()
                ],
                false,
                &cwd
            )
            .paths,
            [
                cwd.join("hero.pixel"),
                cwd.join("../enemy/sheet.png"),
                absolute
            ]
        );
    }

    #[test]
    fn frames_without_a_usable_file_list_are_declined() {
        for frame in [
            "",
            "not json",
            "{\"play\":true}",
            "{\"paths\":[],\"play\":true}",
            "{\"paths\":\"hero.pixel\"}",
            "{\"paths\":[1,2]}",
        ] {
            assert!(Request::parse(frame).is_err(), "{frame:?} was taken");
        }
        // play is optional.
        assert_eq!(
            Request::parse("{\"paths\":[\"hero.pixel\"]}").unwrap(),
            Request {
                paths: vec![PathBuf::from("hero.pixel")],
                play: false
            }
        );
    }

    #[test]
    fn an_oversized_file_list_is_refused_before_sending() {
        let request = Request::new(
            &[PathBuf::from("a".repeat(MAX_FRAME_BYTES))],
            false,
            Path::new("/caller"),
        );
        assert!(request.frame().unwrap_err().contains("allows"));
    }
}
