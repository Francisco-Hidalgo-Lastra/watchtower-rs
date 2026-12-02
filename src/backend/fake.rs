//! A simulated systemd for tests and `--demo`.
//!
//! It serves a fixed set of services on both buses and runs actions as fake jobs.
//! With `chaos` on, `flaky-worker.service` on the user bus fails and recovers on a loop,
//! so the demo shows notifications without touching the real system.

use std::collections::BTreeMap;
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::thread;
use std::time::{Duration, Instant};

use super::{Backend, Command, Event, EventSink};
use crate::model::{Action, ActiveState, Bus, UnitInfo, UnitPatch};

/// Starting this unit always fails, so the demo can show a failed job.
pub const BROKEN_UNIT: &str = "broken-app.service";
pub const FLAKY_UNIT: &str = "flaky-worker.service";

#[derive(Clone, Copy, Debug)]
pub struct FakeConfig {
    /// Pause between the steps of a simulated job.
    pub step: Duration,
    pub chaos: bool,
}

impl FakeConfig {
    pub fn demo() -> Self {
        Self {
            step: Duration::from_millis(600),
            chaos: true,
        }
    }

    #[cfg(test)]
    pub fn instant() -> Self {
        Self {
            step: Duration::ZERO,
            chaos: false,
        }
    }
}

pub struct FakeBackend {
    tx: Sender<Command>,
}

impl FakeBackend {
    pub fn spawn(sink: EventSink, config: FakeConfig) -> Self {
        let (tx, rx) = mpsc::channel::<Command>();
        thread::Builder::new()
            .name("fake-backend".into())
            .spawn(move || {
                let mut sim = Sim::new(sink, config);
                if !sim.start() {
                    return;
                }
                let tick = Duration::from_secs(1);
                loop {
                    match rx.recv_timeout(tick) {
                        Ok(command) => {
                            if !sim.handle(command) {
                                return;
                            }
                        }
                        Err(RecvTimeoutError::Timeout) => {
                            if config.chaos && !sim.chaos_tick() {
                                return;
                            }
                        }
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                }
            })
            .expect("spawn fake backend thread");
        Self { tx }
    }
}

impl Backend for FakeBackend {
    fn send(&self, command: Command) {
        let _ = self.tx.send(command);
    }
}

struct Sim {
    sink: EventSink,
    config: FakeConfig,
    units: BTreeMap<(Bus, String), UnitInfo>,
    next_job: u32,
    started: Instant,
    flaky_failed_at: Option<Instant>,
}

impl Sim {
    fn new(sink: EventSink, config: FakeConfig) -> Self {
        let units = demo_units()
            .into_iter()
            .map(|(bus, info)| ((bus, info.name.clone()), info))
            .collect();
        Self {
            sink,
            config,
            units,
            next_job: 100,
            started: Instant::now(),
            flaky_failed_at: None,
        }
    }

    fn start(&mut self) -> bool {
        Bus::ALL
            .into_iter()
            .all(|bus| self.sink.emit(Event::Connected(bus)) && self.sink.emit(self.snapshot(bus)))
    }

    fn snapshot(&self, bus: Bus) -> Event {
        Event::Snapshot {
            bus,
            units: self
                .units
                .iter()
                .filter(|((b, _), _)| *b == bus)
                .map(|(_, info)| info.clone())
                .collect(),
        }
    }

    fn handle(&mut self, command: Command) -> bool {
        match command {
            Command::Refresh(bus) => self.sink.emit(self.snapshot(bus)),
            Command::Act { bus, unit, action } => self.act(bus, unit, action),
        }
    }

    fn act(&mut self, bus: Bus, unit: String, action: Action) -> bool {
        let Some(info) = self.units.get(&(bus, unit.clone())).cloned() else {
            return self.sink.emit(Event::ActionFailed {
                bus,
                unit: unit.clone(),
                action,
                error: format!("Unit {unit} not found."),
            });
        };
        match action {
            Action::Start | Action::Restart => {
                let id = self.begin_job(bus, &unit, action);
                let fails = unit == BROKEN_UNIT;
                let ok = self.set(bus, &unit, ActiveState::Activating, "start")
                    && self.pause()
                    && if fails {
                        self.set(bus, &unit, ActiveState::Failed, "failed")
                    } else {
                        self.set(bus, &unit, ActiveState::Active, "running")
                    };
                ok && self.end_job(bus, &unit, id, if fails { "failed" } else { "done" })
            }
            Action::Stop => {
                let id = self.begin_job(bus, &unit, action);
                self.set(bus, &unit, ActiveState::Deactivating, "stop-sigterm")
                    && self.pause()
                    && self.set(bus, &unit, ActiveState::Inactive, "dead")
                    && self.end_job(bus, &unit, id, "done")
            }
            Action::Enable | Action::Disable => {
                if !info.can_toggle_enabled() {
                    let state = info.unit_file_state.unwrap_or_default();
                    return self.sink.emit(Event::ActionFailed {
                        bus,
                        unit: unit.clone(),
                        action,
                        error: format!("Unit file {unit} is {state} and can't be toggled."),
                    });
                }
                let state = if action == Action::Enable {
                    "enabled"
                } else {
                    "disabled"
                };
                self.done(bus, &unit, action, None) && self.set_file_state(bus, &unit, state)
            }
            Action::ResetFailed => {
                let ok = self.done(bus, &unit, action, None);
                if info.active_state == ActiveState::Failed {
                    ok && self.set(bus, &unit, ActiveState::Inactive, "dead")
                } else {
                    ok
                }
            }
        }
    }

    fn begin_job(&mut self, bus: Bus, unit: &str, action: Action) -> u32 {
        let id = self.next_job;
        self.next_job += 1;
        self.sink.emit(Event::JobNew {
            bus,
            id,
            unit: unit.to_owned(),
        });
        self.done(bus, unit, action, Some(id));
        id
    }

    fn end_job(&mut self, bus: Bus, unit: &str, id: u32, result: &str) -> bool {
        self.sink.emit(Event::JobRemoved {
            bus,
            id,
            unit: unit.to_owned(),
            result: result.to_owned(),
        })
    }

    fn done(&self, bus: Bus, unit: &str, action: Action, job: Option<u32>) -> bool {
        self.sink.emit(Event::ActionDone {
            bus,
            unit: unit.to_owned(),
            action,
            job,
        })
    }

    fn pause(&self) -> bool {
        if !self.config.step.is_zero() {
            thread::sleep(self.config.step);
        }
        true
    }

    fn set(&mut self, bus: Bus, unit: &str, state: ActiveState, sub: &str) -> bool {
        if let Some(info) = self.units.get_mut(&(bus, unit.to_owned())) {
            info.active_state = state;
            info.sub_state = sub.to_owned();
            info.load_state = "loaded".to_owned();
        }
        self.sink.emit(Event::UnitChanged {
            bus,
            name: unit.to_owned(),
            patch: UnitPatch {
                load_state: Some("loaded".to_owned()),
                active_state: Some(state),
                sub_state: Some(sub.to_owned()),
                ..Default::default()
            },
        })
    }

    fn set_file_state(&mut self, bus: Bus, unit: &str, state: &str) -> bool {
        if let Some(info) = self.units.get_mut(&(bus, unit.to_owned())) {
            info.unit_file_state = Some(state.to_owned());
        }
        self.sink.emit(Event::UnitChanged {
            bus,
            name: unit.to_owned(),
            patch: UnitPatch {
                unit_file_state: Some(state.to_owned()),
                ..Default::default()
            },
        })
    }

    /// Fails the flaky worker every 30 seconds and brings it back 8 seconds later,
    /// the way `Restart=on-failure` would.
    fn chaos_tick(&mut self) -> bool {
        let now = Instant::now();
        match self.flaky_failed_at {
            None if now.duration_since(self.started).as_secs() % 30 == 15 => {
                self.flaky_failed_at = Some(now);
                self.set(Bus::User, FLAKY_UNIT, ActiveState::Failed, "failed")
            }
            Some(at) if now.duration_since(at) >= Duration::from_secs(8) => {
                self.flaky_failed_at = None;
                self.set(
                    Bus::User,
                    FLAKY_UNIT,
                    ActiveState::Activating,
                    "auto-restart",
                ) && self.pause()
                    && self.set(Bus::User, FLAKY_UNIT, ActiveState::Active, "running")
            }
            _ => true,
        }
    }
}

fn demo_units() -> Vec<(Bus, UnitInfo)> {
    use ActiveState::*;
    let unit = |name: &str, description: &str, state: ActiveState, file: Option<&str>| {
        let sub = match state {
            Active => "running",
            Failed => "failed",
            _ => "dead",
        };
        UnitInfo {
            name: name.to_owned(),
            description: description.to_owned(),
            load_state: "loaded".to_owned(),
            active_state: state,
            sub_state: sub.to_owned(),
            unit_file_state: file.map(str::to_owned),
        }
    };
    let unloaded = |name: &str| UnitInfo::unloaded(name.to_owned(), "disabled".to_owned());

    let system = vec![
        unit("sshd.service", "OpenSSH Daemon", Active, Some("enabled")),
        unit(
            "NetworkManager.service",
            "Network Manager",
            Active,
            Some("enabled"),
        ),
        unit(
            "systemd-journald.service",
            "Journal Service",
            Active,
            Some("static"),
        ),
        unit(
            "systemd-logind.service",
            "User Login Management",
            Active,
            Some("static"),
        ),
        unit(
            "bluetooth.service",
            "Bluetooth service",
            Active,
            Some("enabled"),
        ),
        unit("cups.service", "CUPS Scheduler", Inactive, Some("disabled")),
        unit(
            "docker.service",
            "Docker Application Container Engine",
            Active,
            Some("enabled"),
        ),
        unit(
            "nginx.service",
            "A high performance web server and a reverse proxy server",
            Active,
            Some("enabled"),
        ),
        unit(
            "postgresql.service",
            "PostgreSQL database server",
            Active,
            Some("enabled"),
        ),
        unit(
            BROKEN_UNIT,
            "Internal API (misconfigured)",
            Failed,
            Some("enabled"),
        ),
        unit(
            "backup.service",
            "Nightly restic backup",
            Inactive,
            Some("static"),
        ),
        unit(
            "fstrim.service",
            "Discard unused filesystem blocks",
            Inactive,
            Some("static"),
        ),
        unit(
            "avahi-daemon.service",
            "Avahi mDNS/DNS-SD Stack",
            Active,
            Some("enabled"),
        ),
        unit(
            "power-profiles-daemon.service",
            "Power Profiles daemon",
            Active,
            Some("enabled"),
        ),
        unloaded("httpd.service"),
        unloaded("libvirtd.service"),
    ];
    let user = vec![
        unit(
            "pipewire.service",
            "PipeWire Multimedia Service",
            Active,
            Some("enabled"),
        ),
        unit(
            "wireplumber.service",
            "Multimedia Service Session Manager",
            Active,
            Some("enabled"),
        ),
        unit(
            "syncthing.service",
            "Syncthing - Open Source Continuous File Synchronization",
            Active,
            Some("enabled"),
        ),
        unit(FLAKY_UNIT, "Queue worker", Active, Some("enabled")),
        unit(
            "mpd.service",
            "Music Player Daemon",
            Inactive,
            Some("disabled"),
        ),
        unloaded("ssh-agent.service"),
    ];
    system
        .into_iter()
        .map(|u| (Bus::System, u))
        .chain(user.into_iter().map(|u| (Bus::User, u)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Model;
    use std::sync::mpsc::Receiver;

    fn spawn() -> (FakeBackend, Receiver<Event>, Model) {
        let (tx, rx) = mpsc::channel();
        let backend = FakeBackend::spawn(EventSink::new(tx, || {}), FakeConfig::instant());
        let mut model = Model::default();
        // Connected + Snapshot for each bus.
        for _ in 0..4 {
            let event = rx.recv_timeout(Duration::from_secs(2)).unwrap();
            model.apply(event, Instant::now());
        }
        (backend, rx, model)
    }

    /// Applies events until `done` holds, returning every transition seen on the way.
    fn drain_until(
        rx: &Receiver<Event>,
        model: &mut Model,
        done: impl Fn(&Model) -> bool,
    ) -> Vec<crate::model::Transition> {
        let mut transitions = Vec::new();
        while !done(model) {
            let event = rx.recv_timeout(Duration::from_secs(2)).expect("event");
            transitions.extend(model.apply(event, Instant::now()));
        }
        transitions
    }

    #[test]
    fn start_runs_a_job_marked_as_own() {
        let (backend, rx, mut model) = spawn();
        assert!(model.bus(Bus::System).loaded && model.bus(Bus::User).loaded);

        model.mark_submitted(Bus::System, "cups.service");
        backend.send(Command::Act {
            bus: Bus::System,
            unit: "cups.service".into(),
            action: Action::Start,
        });
        let transitions = drain_until(&rx, &mut model, |m| {
            let row = m.unit(Bus::System, "cups.service").unwrap();
            row.info.active_state == ActiveState::Active && row.job.is_none()
        });
        assert_eq!(transitions.len(), 1);
        assert!(transitions[0].initiated_here);
    }

    #[test]
    fn broken_unit_reports_failed_job() {
        let (backend, rx, mut model) = spawn();
        model.mark_submitted(Bus::System, BROKEN_UNIT);
        backend.send(Command::Act {
            bus: Bus::System,
            unit: BROKEN_UNIT.into(),
            action: Action::Restart,
        });
        drain_until(&rx, &mut model, |m| {
            m.unit(Bus::System, BROKEN_UNIT).unwrap().error.is_some()
        });
        assert_eq!(
            model
                .unit(Bus::System, BROKEN_UNIT)
                .unwrap()
                .error
                .as_deref(),
            Some("Job failed")
        );
    }

    #[test]
    fn static_units_cannot_be_disabled() {
        let (backend, rx, mut model) = spawn();
        backend.send(Command::Act {
            bus: Bus::System,
            unit: "systemd-journald.service".into(),
            action: Action::Disable,
        });
        drain_until(&rx, &mut model, |m| {
            m.unit(Bus::System, "systemd-journald.service")
                .unwrap()
                .error
                .is_some()
        });
    }
}
