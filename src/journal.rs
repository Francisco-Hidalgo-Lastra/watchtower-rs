//! Recent journal lines for one unit, read by spawning `journalctl`.

use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Duration;

use crate::model::Bus;

pub const INITIAL_LINES: usize = 200;
/// In follow mode older lines are dropped past this count.
pub const MAX_LINES: usize = 5000;

/// journalctl prints this on stderr when the user can't read the system journal.
const NO_PERMISSION_HINT: &str = "not seeing messages from other users and the system";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    Loading,
    Ready,
    NoPermission,
    Error(String),
}

enum Message {
    Line(String),
    Stderr(String),
    Exited(Option<String>),
}

pub type Wake = Arc<dyn Fn() + Send + Sync>;

pub struct Journal {
    pub bus: Bus,
    pub unit: String,
    pub follow: bool,
    pub lines: Vec<String>,
    pub status: Status,
    saw_permission_hint: bool,
    rx: Receiver<Message>,
    child: Option<Child>,
}

impl Journal {
    pub fn open(bus: Bus, unit: &str, follow: bool, demo: bool, wake: Wake) -> Self {
        let (tx, rx) = mpsc::channel();
        let child = if demo {
            spawn_demo(unit.to_owned(), follow, tx, wake);
            None
        } else {
            match spawn_journalctl(bus, unit, follow, tx.clone(), wake.clone()) {
                Ok(child) => Some(child),
                Err(e) => {
                    let _ = tx.send(Message::Exited(Some(format!("can't run journalctl: {e}"))));
                    wake();
                    None
                }
            }
        };
        Self {
            bus,
            unit: unit.to_owned(),
            follow,
            lines: Vec::new(),
            status: Status::Loading,
            saw_permission_hint: false,
            rx,
            child,
        }
    }

    pub fn is_for(&self, bus: Bus, unit: &str) -> bool {
        self.bus == bus && self.unit == unit
    }

    /// Pulls in whatever the reader threads produced since the last frame.
    pub fn poll(&mut self) {
        while let Ok(msg) = self.rx.try_recv() {
            match msg {
                Message::Line(line) => {
                    if line == "-- No entries --" {
                        continue;
                    }
                    self.lines.push(line);
                    self.status = Status::Ready;
                }
                Message::Stderr(line) => {
                    if line.contains(NO_PERMISSION_HINT) {
                        self.saw_permission_hint = true;
                    } else if !line.trim().is_empty() {
                        log::debug!("journalctl: {line}");
                    }
                }
                Message::Exited(error) => {
                    self.status = match error {
                        Some(e) => Status::Error(e),
                        None => Status::Ready,
                    };
                }
            }
        }
        if self.saw_permission_hint && self.lines.is_empty() {
            self.status = Status::NoPermission;
        }
        if self.lines.len() > MAX_LINES {
            self.lines.drain(..self.lines.len() - MAX_LINES);
        }
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn spawn_journalctl(
    bus: Bus,
    unit: &str,
    follow: bool,
    tx: Sender<Message>,
    wake: Wake,
) -> std::io::Result<Child> {
    let mut cmd = Command::new("journalctl");
    if bus == Bus::User {
        cmd.arg("--user");
    }
    cmd.args(["--no-pager", "--output=short-iso", "--lines"])
        .arg(INITIAL_LINES.to_string())
        .arg("--unit")
        .arg(unit);
    if follow {
        cmd.arg("--follow");
    }
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");

    let stderr_tx = tx.clone();
    let stderr_wake = wake.clone();
    let stderr_reader = thread::spawn(move || {
        forward_lines(stderr, &stderr_tx, &*stderr_wake, Message::Stderr);
    });
    thread::spawn(move || {
        forward_lines(stdout, &tx, &*wake, Message::Line);
        // stdout closes when journalctl exits. Wait for stderr so the hint arrives first.
        let _ = stderr_reader.join();
        let _ = tx.send(Message::Exited(None));
        wake();
    });
    Ok(child)
}

fn forward_lines(
    stream: impl Read,
    tx: &Sender<Message>,
    wake: &(dyn Fn() + Send + Sync),
    wrap: fn(String) -> Message,
) {
    for line in BufReader::new(stream).lines() {
        let Ok(line) = line else { break };
        if tx.send(wrap(line)).is_err() {
            break;
        }
        wake();
    }
}

fn spawn_demo(unit: String, follow: bool, tx: Sender<Message>, wake: Wake) {
    thread::spawn(move || {
        let program = unit.trim_end_matches(".service").to_owned();
        let samples = [
            "Started worker pool with 4 threads",
            "Listening on 127.0.0.1:8080",
            "Health check passed",
            "Reloaded configuration from /etc/demo/config.toml",
            "Processed 128 jobs in 2.4s",
        ];
        for i in 0..24 {
            let line = format!(
                "2026-11-25T09:{:02}:{:02}+01:00 demo-host {program}[1204]: {}",
                i / 4,
                (i * 13) % 60,
                samples[i % samples.len()]
            );
            if tx.send(Message::Line(line)).is_err() {
                return;
            }
        }
        wake();
        if !follow {
            let _ = tx.send(Message::Exited(None));
            wake();
            return;
        }
        for i in 0.. {
            thread::sleep(Duration::from_secs(2));
            let line = format!(
                "2026-11-25T10:00:{:02}+01:00 demo-host {program}[1204]: Heartbeat {i}",
                i % 60
            );
            if tx.send(Message::Line(line)).is_err() {
                return;
            }
            wake();
        }
    });
}
