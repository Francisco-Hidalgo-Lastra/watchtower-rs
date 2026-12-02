//! The real backend: talks to systemd's system and user managers over D-Bus.
//!
//! Each bus gets a supervisor thread that connects, calls `Subscribe()`, sends a full
//! snapshot, then turns systemd's signals into events. When the connection or the signal
//! stream fails, it reports the error and reconnects with exponential backoff.
//! A command thread runs each action on its own thread, so a polkit prompt waiting for
//! a password doesn't hold up other commands.

use std::collections::HashMap;
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow};
use zbus::blocking::{Connection, MessageIterator, Proxy};
use zbus::message::Type as MessageType;
use zbus::proxy::{CacheProperties, MethodFlags};
use zbus::zvariant::{OwnedObjectPath, OwnedValue};
use zbus::{MatchRule, Message};

use super::{Backend, Command, Event, EventSink};
use crate::model::{Action, ActiveState, Bus, UnitInfo, UnitPatch};

const DEST: &str = "org.freedesktop.systemd1";
const MANAGER_PATH: &str = "/org/freedesktop/systemd1";
const MANAGER: &str = "org.freedesktop.systemd1.Manager";
const UNIT_IFACE: &str = "org.freedesktop.systemd1.Unit";
const PROPERTIES_IFACE: &str = "org.freedesktop.DBus.Properties";
const UNIT_PATH_PREFIX: &str = "/org/freedesktop/systemd1/unit/";

const MAX_BACKOFF: Duration = Duration::from_secs(30);

type SharedConnection = Arc<Mutex<Option<Connection>>>;

pub struct DbusBackend {
    tx: Sender<Command>,
}

impl DbusBackend {
    pub fn spawn(sink: EventSink) -> Self {
        let system: SharedConnection = Arc::default();
        let user: SharedConnection = Arc::default();

        for (bus, shared) in [(Bus::System, &system), (Bus::User, &user)] {
            let shared = shared.clone();
            let sink = sink.clone();
            thread::Builder::new()
                .name(format!("dbus-{}", bus.label().to_lowercase()))
                .spawn(move || supervise(bus, &shared, &sink))
                .expect("spawn D-Bus supervisor thread");
        }

        let (tx, rx) = mpsc::channel::<Command>();
        thread::Builder::new()
            .name("dbus-commands".into())
            .spawn(move || {
                for command in rx {
                    let bus = match &command {
                        Command::Refresh(bus) | Command::Act { bus, .. } => *bus,
                    };
                    let shared = match bus {
                        Bus::System => &system,
                        Bus::User => &user,
                    };
                    let conn = shared.lock().unwrap().clone();
                    let sink = sink.clone();
                    thread::spawn(move || run_command(bus, conn, command, &sink));
                }
            })
            .expect("spawn D-Bus command thread");

        Self { tx }
    }
}

impl Backend for DbusBackend {
    fn send(&self, command: Command) {
        let _ = self.tx.send(command);
    }
}

fn connect(bus: Bus) -> zbus::Result<Connection> {
    match bus {
        Bus::System => Connection::system(),
        Bus::User => Connection::session(),
    }
}

/// Signals that the UI has gone away and the thread should exit.
struct Shutdown;

fn supervise(bus: Bus, shared: &SharedConnection, sink: &EventSink) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let result = connect(bus).map_err(anyhow::Error::from).and_then(|conn| {
            backoff = Duration::from_secs(1);
            listen(bus, &conn, shared, sink)
        });
        *shared.lock().unwrap() = None;
        let error = match result {
            Ok(Shutdown) => return,
            Err(e) => e,
        };
        log::warn!("{} bus: {error:#}", bus.label());
        let event = Event::Disconnected {
            bus,
            error: format!("{error:#}"),
        };
        if !sink.emit(event) {
            return;
        }
        thread::sleep(backoff);
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

fn listen(
    bus: Bus,
    conn: &Connection,
    shared: &SharedConnection,
    sink: &EventSink,
) -> Result<Shutdown> {
    // Install the match rule before Subscribe() so no signal falls in between.
    let rule = MatchRule::builder()
        .msg_type(MessageType::Signal)
        .sender(DEST)?
        .build();
    let signals = MessageIterator::for_match_rule(rule, conn, Some(4096))?;
    manager(conn)?
        .call::<_, _, ()>("Subscribe", &())
        .context("Subscribe")?;
    *shared.lock().unwrap() = Some(conn.clone());

    if !sink.emit(Event::Connected(bus)) {
        return Ok(Shutdown);
    }
    let units = snapshot(conn)?;
    if !sink.emit(Event::Snapshot { bus, units }) {
        return Ok(Shutdown);
    }

    for msg in signals {
        let msg = msg?;
        match signal_to_event(bus, conn, &msg) {
            Ok(Some(event)) => {
                if !sink.emit(event) {
                    return Ok(Shutdown);
                }
            }
            Ok(None) => {}
            Err(e) => log::debug!("{} bus: skipping signal: {e:#}", bus.label()),
        }
    }
    Err(anyhow!("signal stream closed"))
}

fn signal_to_event(bus: Bus, conn: &Connection, msg: &Message) -> Result<Option<Event>> {
    let header = msg.header();
    let (Some(iface), Some(member)) = (header.interface(), header.member()) else {
        return Ok(None);
    };
    let body = msg.body();
    let event = match (iface.as_str(), member.as_str()) {
        (MANAGER, "UnitNew") => {
            let (name, path): (String, OwnedObjectPath) = body.deserialize()?;
            if !is_service(&name) {
                return Ok(None);
            }
            let patch = fetch_unit(conn, path.as_str())?;
            Event::UnitChanged { bus, name, patch }
        }
        (MANAGER, "UnitRemoved") => {
            let (name, _): (String, OwnedObjectPath) = body.deserialize()?;
            if !is_service(&name) {
                return Ok(None);
            }
            Event::UnitRemoved { bus, name }
        }
        (MANAGER, "JobNew") => {
            let (id, _, unit): (u32, OwnedObjectPath, String) = body.deserialize()?;
            if !is_service(&unit) {
                return Ok(None);
            }
            Event::JobNew { bus, id, unit }
        }
        (MANAGER, "JobRemoved") => {
            let (id, _, unit, result): (u32, OwnedObjectPath, String, String) =
                body.deserialize()?;
            if !is_service(&unit) {
                return Ok(None);
            }
            Event::JobRemoved {
                bus,
                id,
                unit,
                result,
            }
        }
        // A daemon-reload finished: unit files may have appeared, vanished or changed state.
        (MANAGER, "Reloading") => {
            let reloading: bool = body.deserialize()?;
            if reloading {
                return Ok(None);
            }
            Event::Snapshot {
                bus,
                units: snapshot(conn)?,
            }
        }
        (PROPERTIES_IFACE, "PropertiesChanged") => {
            let Some(name) = header.path().and_then(|p| unit_name_from_path(p.as_str())) else {
                return Ok(None);
            };
            let (changed_iface, changed, _invalidated): (
                String,
                HashMap<String, OwnedValue>,
                Vec<String>,
            ) = body.deserialize()?;
            if changed_iface != UNIT_IFACE || !is_service(&name) {
                return Ok(None);
            }
            Event::UnitChanged {
                bus,
                name,
                patch: patch_from_props(&changed),
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(event))
}

fn run_command(bus: Bus, conn: Option<Connection>, command: Command, sink: &EventSink) {
    match command {
        Command::Refresh(_) => {
            let Some(conn) = conn else { return };
            match snapshot(&conn) {
                Ok(units) => {
                    sink.emit(Event::Snapshot { bus, units });
                }
                Err(e) => log::warn!("{} bus: refresh failed: {e:#}", bus.label()),
            }
        }
        Command::Act { unit, action, .. } => {
            let result = conn
                .ok_or_else(|| anyhow!("not connected to the {} bus", bus.label()))
                .and_then(|conn| {
                    let job = run_action(&conn, &unit, action)?;
                    Ok((conn, job))
                });
            match result {
                Ok((conn, job)) => {
                    sink.emit(Event::ActionDone {
                        bus,
                        unit: unit.clone(),
                        action,
                        job,
                    });
                    // systemd doesn't emit a change signal for UnitFileState, so read it back.
                    if matches!(action, Action::Enable | Action::Disable) {
                        match unit_file_state(&conn, &unit) {
                            Ok(state) => {
                                sink.emit(Event::UnitChanged {
                                    bus,
                                    name: unit,
                                    patch: UnitPatch {
                                        unit_file_state: Some(state),
                                        ..Default::default()
                                    },
                                });
                            }
                            Err(e) => log::warn!("reading UnitFileState of {unit}: {e:#}"),
                        }
                    }
                }
                Err(e) => {
                    sink.emit(Event::ActionFailed {
                        bus,
                        unit,
                        action,
                        error: describe(&e),
                    });
                }
            }
        }
    }
}

/// Runs one action and returns the job id systemd queued for it, if any.
fn run_action(conn: &Connection, unit: &str, action: Action) -> Result<Option<u32>> {
    let manager = manager(conn)?;
    // Lets polkit show a password prompt for system units instead of refusing outright.
    let flags = MethodFlags::AllowInteractiveAuth.into();
    let job = match action {
        Action::Start | Action::Stop | Action::Restart => {
            let method = match action {
                Action::Start => "StartUnit",
                Action::Stop => "StopUnit",
                _ => "RestartUnit",
            };
            let job: Option<OwnedObjectPath> =
                manager.call_with_flags(method, flags, &(unit, "replace"))?;
            job.and_then(|p| job_id(p.as_str()))
        }
        Action::Enable => {
            let _: Option<(bool, Vec<UnitFileChange>)> =
                manager.call_with_flags("EnableUnitFiles", flags, &(vec![unit], false, false))?;
            reload(&manager)?;
            None
        }
        Action::Disable => {
            let _: Option<Vec<UnitFileChange>> =
                manager.call_with_flags("DisableUnitFiles", flags, &(vec![unit], false))?;
            reload(&manager)?;
            None
        }
        Action::ResetFailed => {
            let _: Option<()> = manager.call_with_flags("ResetFailedUnit", flags, &(unit,))?;
            None
        }
    };
    Ok(job)
}

/// `systemctl enable` and `disable` reload the manager afterwards, so we do too.
fn reload(manager: &Proxy<'_>) -> Result<()> {
    let flags = MethodFlags::AllowInteractiveAuth.into();
    let _: Option<()> = manager
        .call_with_flags("Reload", flags, &())
        .context("daemon-reload")?;
    Ok(())
}

fn manager(conn: &Connection) -> zbus::Result<Proxy<'static>> {
    zbus::blocking::proxy::Builder::new(conn)
        .destination(DEST)?
        .path(MANAGER_PATH)?
        .interface(MANAGER)?
        .cache_properties(CacheProperties::No)
        .build()
}

/// One `(type, file, destination)` entry from EnableUnitFiles or DisableUnitFiles.
type UnitFileChange = (String, String, String);

type ListUnitsRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    OwnedObjectPath,
    u32,
    String,
    OwnedObjectPath,
);

/// Lists loaded services, then adds every installed service file that isn't loaded.
fn snapshot(conn: &Connection) -> Result<Vec<UnitInfo>> {
    let manager = manager(conn)?;
    let loaded: Vec<ListUnitsRow> = manager.call("ListUnits", &()).context("ListUnits")?;
    let files: Vec<(String, String)> = manager
        .call("ListUnitFiles", &())
        .context("ListUnitFiles")?;

    let mut file_states: HashMap<String, String> = files
        .into_iter()
        .filter_map(|(path, state)| {
            let name = path.rsplit('/').next()?.to_owned();
            // Templates like getty@.service can't run without an instance name.
            (is_service(&name) && !name.contains("@.")).then_some((name, state))
        })
        .collect();

    let mut units: Vec<UnitInfo> = loaded
        .into_iter()
        .filter(|row| is_service(&row.0))
        .map(|(name, description, load_state, active, sub_state, ..)| {
            let unit_file_state = file_states.remove(&name);
            UnitInfo {
                name,
                description,
                load_state,
                active_state: ActiveState::parse(&active),
                sub_state,
                unit_file_state,
            }
        })
        .collect();
    units.extend(
        file_states
            .into_iter()
            .map(|(name, state)| UnitInfo::unloaded(name, state)),
    );
    Ok(units)
}

fn fetch_unit(conn: &Connection, path: &str) -> Result<UnitPatch> {
    let props = Proxy::new(conn, DEST, path.to_owned(), PROPERTIES_IFACE)?;
    let all: HashMap<String, OwnedValue> = props.call("GetAll", &(UNIT_IFACE,))?;
    Ok(patch_from_props(&all))
}

fn unit_file_state(conn: &Connection, unit: &str) -> Result<String> {
    Ok(manager(conn)?.call("GetUnitFileState", &(unit,))?)
}

fn patch_from_props(props: &HashMap<String, OwnedValue>) -> UnitPatch {
    let get = |key: &str| -> Option<String> {
        props
            .get(key)
            .and_then(|v| v.downcast_ref::<&str>().ok())
            .map(str::to_owned)
    };
    UnitPatch {
        description: get("Description"),
        load_state: get("LoadState"),
        active_state: get("ActiveState").map(|s| ActiveState::parse(&s)),
        sub_state: get("SubState"),
        unit_file_state: get("UnitFileState").filter(|s| !s.is_empty()),
    }
}

fn is_service(name: &str) -> bool {
    name.ends_with(".service")
}

fn job_id(path: &str) -> Option<u32> {
    path.rsplit('/').next()?.parse().ok()
}

/// Reverses systemd's object path escaping: `_2e` becomes `.`, `_2d` becomes `-`, and so on.
fn unit_name_from_path(path: &str) -> Option<String> {
    let escaped = path.strip_prefix(UNIT_PATH_PREFIX)?.as_bytes();
    let mut out = Vec::with_capacity(escaped.len());
    let mut i = 0;
    while i < escaped.len() {
        if escaped[i] == b'_' {
            let hex = std::str::from_utf8(escaped.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(escaped[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Turns a D-Bus error into the message systemd or polkit gave, without the error name.
fn describe(error: &anyhow::Error) -> String {
    match error.downcast_ref::<zbus::Error>() {
        Some(zbus::Error::MethodError(name, message, _)) => {
            message.clone().unwrap_or_else(|| name.as_str().to_owned())
        }
        _ => format!("{error:#}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unescapes_unit_paths() {
        assert_eq!(
            unit_name_from_path("/org/freedesktop/systemd1/unit/systemd_2djournald_2eservice")
                .as_deref(),
            Some("systemd-journald.service")
        );
        assert_eq!(
            unit_name_from_path("/org/freedesktop/systemd1/unit/_31_2emount").as_deref(),
            Some("1.mount")
        );
        assert_eq!(
            unit_name_from_path("/org/freedesktop/systemd1/job/12"),
            None
        );
    }

    /// Talks to the real managers. Run with `cargo test -- --ignored`.
    #[test]
    #[ignore = "needs a running systemd"]
    fn live_snapshot_lists_services() {
        for bus in Bus::ALL {
            let conn = connect(bus).expect("connect");
            let units = snapshot(&conn).expect("snapshot");
            assert!(units.iter().all(|u| is_service(&u.name)));
            assert!(
                units.iter().any(|u| u.active_state == ActiveState::Active),
                "{bus:?}: nothing active"
            );
            let loaded = units.iter().find(|u| u.is_loaded()).expect("a loaded unit");
            let path: OwnedObjectPath = manager(&conn)
                .unwrap()
                .call("GetUnit", &(loaded.name.as_str(),))
                .expect("GetUnit");
            assert_eq!(
                unit_name_from_path(path.as_str()).as_deref(),
                Some(loaded.name.as_str())
            );
            let patch = fetch_unit(&conn, path.as_str()).expect("GetAll");
            assert!(patch.active_state.is_some() && patch.load_state.is_some());
        }
    }

    #[test]
    #[ignore = "needs a running systemd"]
    fn live_subscribe_and_unknown_unit_error() {
        let conn = connect(Bus::User).expect("connect");
        manager(&conn)
            .unwrap()
            .call::<_, _, ()>("Subscribe", &())
            .expect("Subscribe");
        let err = run_action(&conn, "does-not-exist-watchtower.service", Action::Start)
            .expect_err("unknown unit must fail");
        let text = describe(&err);
        assert!(text.contains("not found"), "{text}");
    }

    /// Starts a transient user unit and checks its signals arrive as events.
    #[test]
    #[ignore = "needs a running systemd"]
    fn live_signals_for_transient_unit() {
        let (tx, rx) = mpsc::channel();
        let sink = EventSink::new(tx, || {});
        let shared = SharedConnection::default();
        thread::spawn(move || supervise(Bus::User, &shared, &sink));

        // Wait for the initial snapshot so the subscription is in place.
        loop {
            match rx.recv_timeout(Duration::from_secs(5)).expect("snapshot") {
                Event::Snapshot { .. } => break,
                Event::Disconnected { error, .. } => panic!("{error}"),
                _ => {}
            }
        }

        let unit = format!("watchtower-probe-{}.service", std::process::id());
        let status = std::process::Command::new("systemd-run")
            .args([
                "--user",
                "--quiet",
                "--collect",
                "--unit",
                &unit,
                "sleep",
                "2",
            ])
            .status()
            .expect("systemd-run");
        assert!(status.success());

        let (mut job_new, mut active) = (false, false);
        while !(job_new && active) {
            match rx.recv_timeout(Duration::from_secs(5)).expect("signal") {
                Event::JobNew { unit: u, .. } if u == unit => job_new = true,
                Event::UnitChanged { name, patch, .. }
                    if name == unit && patch.active_state == Some(ActiveState::Active) =>
                {
                    active = true
                }
                _ => {}
            }
        }
    }

    #[test]
    fn parses_job_ids() {
        assert_eq!(job_id("/org/freedesktop/systemd1/job/4711"), Some(4711));
    }
}
