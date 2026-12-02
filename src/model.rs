//! Unit state for both buses, and the reducer that applies backend events to it.
//!
//! The reducer is pure: it takes the event and the current time, mutates the model,
//! and returns the settled-state transitions it saw. The app decides which of those
//! become desktop notifications.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::backend::Event;

/// How long after one of our own jobs finishes we keep treating state changes as ours.
/// systemd can emit the final `PropertiesChanged` slightly after `JobRemoved`.
pub const OWN_ACTION_GRACE: Duration = Duration::from_secs(3);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Bus {
    System,
    User,
}

impl Bus {
    pub const ALL: [Bus; 2] = [Bus::System, Bus::User];

    pub fn label(self) -> &'static str {
        match self {
            Bus::System => "System",
            Bus::User => "User",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveState {
    Active,
    Reloading,
    Inactive,
    Failed,
    Activating,
    Deactivating,
    Maintenance,
    Refreshing,
    Unknown,
}

impl ActiveState {
    pub fn parse(s: &str) -> Self {
        match s {
            "active" => Self::Active,
            "reloading" => Self::Reloading,
            "inactive" => Self::Inactive,
            "failed" => Self::Failed,
            "activating" => Self::Activating,
            "deactivating" => Self::Deactivating,
            "maintenance" => Self::Maintenance,
            "refreshing" => Self::Refreshing,
            _ => Self::Unknown,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Reloading => "reloading",
            Self::Inactive => "inactive",
            Self::Failed => "failed",
            Self::Activating => "activating",
            Self::Deactivating => "deactivating",
            Self::Maintenance => "maintenance",
            Self::Refreshing => "refreshing",
            Self::Unknown => "unknown",
        }
    }

    /// Settled states are the ones notifications compare. Transient states such as
    /// `activating` are skipped, so a restart reads as active to active, not two changes.
    pub fn is_settled(self) -> bool {
        matches!(self, Self::Active | Self::Inactive | Self::Failed)
    }
}

impl fmt::Display for ActiveState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Start,
    Stop,
    Restart,
    Enable,
    Disable,
    ResetFailed,
}

impl Action {
    pub fn label(self) -> &'static str {
        match self {
            Action::Start => "Start",
            Action::Stop => "Stop",
            Action::Restart => "Restart",
            Action::Enable => "Enable",
            Action::Disable => "Disable",
            Action::ResetFailed => "Reset failed",
        }
    }

    /// Actions that ask for confirmation on the system bus.
    pub fn is_destructive(self) -> bool {
        matches!(self, Action::Stop | Action::Disable)
    }
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// `load_state` value for units that exist only as an installed unit file.
pub const NOT_LOADED: &str = "not-loaded";

#[derive(Clone, Debug, PartialEq)]
pub struct UnitInfo {
    pub name: String,
    pub description: String,
    pub load_state: String,
    pub active_state: ActiveState,
    pub sub_state: String,
    /// `enabled`, `disabled`, `static`, ... `None` when systemd has no unit file for it.
    pub unit_file_state: Option<String>,
}

impl UnitInfo {
    pub fn unloaded(name: String, unit_file_state: String) -> Self {
        Self {
            name,
            description: String::new(),
            load_state: NOT_LOADED.to_owned(),
            active_state: ActiveState::Inactive,
            sub_state: "dead".to_owned(),
            unit_file_state: Some(unit_file_state),
        }
    }

    pub fn is_loaded(&self) -> bool {
        self.load_state != NOT_LOADED
    }

    pub fn is_enabled(&self) -> bool {
        matches!(
            self.unit_file_state.as_deref(),
            Some("enabled" | "enabled-runtime" | "alias")
        )
    }

    /// Enable and disable only make sense for units with an `[Install]` section.
    pub fn can_toggle_enabled(&self) -> bool {
        matches!(
            self.unit_file_state.as_deref(),
            Some("enabled" | "enabled-runtime" | "disabled")
        )
    }
}

/// A partial update from `PropertiesChanged` or a property fetch.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UnitPatch {
    pub description: Option<String>,
    pub load_state: Option<String>,
    pub active_state: Option<ActiveState>,
    pub sub_state: Option<String>,
    pub unit_file_state: Option<String>,
}

impl UnitPatch {
    fn apply(self, info: &mut UnitInfo) {
        if let Some(v) = self.description {
            info.description = v;
        }
        if let Some(v) = self.load_state {
            info.load_state = v;
        }
        if let Some(v) = self.active_state {
            info.active_state = v;
        }
        if let Some(v) = self.sub_state {
            info.sub_state = v;
        }
        if let Some(v) = self.unit_file_state {
            info.unit_file_state = Some(v);
        }
    }

    fn into_info(self, name: String) -> UnitInfo {
        let mut info = UnitInfo {
            name,
            description: String::new(),
            load_state: "loaded".to_owned(),
            active_state: ActiveState::Unknown,
            sub_state: String::new(),
            unit_file_state: None,
        };
        self.apply(&mut info);
        info
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Job {
    pub id: u32,
    /// True when Watchtower submitted the action that created this job.
    pub own: bool,
}

#[derive(Clone, Debug)]
pub struct UnitRow {
    pub info: UnitInfo,
    pub job: Option<Job>,
    /// The last error from an action or job on this unit, shown in the details panel.
    pub error: Option<String>,
    /// The last settled `ActiveState`, used to detect transitions.
    settled: Option<ActiveState>,
    /// Set when the user submits an action, cleared when its job appears or the call returns.
    own_pending: bool,
    /// Job id returned by our own method call, in case `JobNew` arrives after the reply.
    own_expected_job: Option<u32>,
    own_grace_until: Option<Instant>,
}

impl UnitRow {
    fn new(info: UnitInfo) -> Self {
        let settled = info.active_state.is_settled().then_some(info.active_state);
        Self {
            info,
            job: None,
            error: None,
            settled,
            own_pending: false,
            own_expected_job: None,
            own_grace_until: None,
        }
    }

    fn is_own(&self, now: Instant) -> bool {
        self.own_pending
            || self.job.is_some_and(|j| j.own)
            || self.own_grace_until.is_some_and(|t| now < t)
    }

    /// Records the current state as settled and reports a change from the previous one.
    fn settle(&mut self, bus: Bus, now: Instant) -> Option<Transition> {
        let new = self.info.active_state;
        if !new.is_settled() {
            return None;
        }
        let old = self.settled.replace(new)?;
        let kind = TransitionKind::classify(old, new)?;
        Some(Transition {
            bus,
            unit: self.info.name.clone(),
            kind,
            sub_state: self.info.sub_state.clone(),
            initiated_here: self.is_own(now),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransitionKind {
    Failed,
    Stopped,
    Started,
    Recovered,
}

impl TransitionKind {
    fn classify(old: ActiveState, new: ActiveState) -> Option<Self> {
        use ActiveState::*;
        match (old, new) {
            (o, Failed) if o != Failed => Some(Self::Failed),
            (Active, Inactive) => Some(Self::Stopped),
            (Inactive, Active) => Some(Self::Started),
            (Failed, Active) => Some(Self::Recovered),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transition {
    pub bus: Bus,
    pub unit: String,
    pub kind: TransitionKind,
    pub sub_state: String,
    /// True when the change came from an action submitted in Watchtower.
    pub initiated_here: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Connection {
    #[default]
    Connecting,
    Connected,
    Disconnected(String),
}

#[derive(Debug, Default)]
pub struct BusState {
    pub connection: Connection,
    pub units: BTreeMap<String, UnitRow>,
    /// True once the first snapshot arrived.
    pub loaded: bool,
}

#[derive(Debug, Default)]
pub struct Model {
    system: BusState,
    user: BusState,
}

impl Model {
    pub fn bus(&self, bus: Bus) -> &BusState {
        match bus {
            Bus::System => &self.system,
            Bus::User => &self.user,
        }
    }

    fn bus_mut(&mut self, bus: Bus) -> &mut BusState {
        match bus {
            Bus::System => &mut self.system,
            Bus::User => &mut self.user,
        }
    }

    pub fn unit(&self, bus: Bus, name: &str) -> Option<&UnitRow> {
        self.bus(bus).units.get(name)
    }

    /// Call right before sending an action, so the state changes it causes are not
    /// reported as unexpected.
    pub fn mark_submitted(&mut self, bus: Bus, name: &str) {
        if let Some(row) = self.bus_mut(bus).units.get_mut(name) {
            row.own_pending = true;
            row.error = None;
        }
    }

    pub fn apply(&mut self, event: Event, now: Instant) -> Vec<Transition> {
        let mut out = Vec::new();
        match event {
            Event::Connected(bus) => self.bus_mut(bus).connection = Connection::Connected,
            Event::Disconnected { bus, error } => {
                self.bus_mut(bus).connection = Connection::Disconnected(error);
            }
            Event::Snapshot { bus, units } => {
                let state = self.bus_mut(bus);
                let mut old = std::mem::take(&mut state.units);
                for info in units {
                    let name = info.name.clone();
                    let row = match old.remove(&name) {
                        Some(mut row) => {
                            row.info = info;
                            out.extend(row.settle(bus, now));
                            row
                        }
                        None => UnitRow::new(info),
                    };
                    state.units.insert(name, row);
                }
                state.loaded = true;
            }
            Event::UnitChanged { bus, name, patch } => {
                let units = &mut self.bus_mut(bus).units;
                match units.get_mut(&name) {
                    Some(row) => {
                        patch.apply(&mut row.info);
                        out.extend(row.settle(bus, now));
                    }
                    None => {
                        let info = patch.into_info(name.clone());
                        units.insert(name, UnitRow::new(info));
                    }
                }
            }
            Event::UnitRemoved { bus, name } => {
                let units = &mut self.bus_mut(bus).units;
                let keep_file = units
                    .get(&name)
                    .and_then(|r| r.info.unit_file_state.clone());
                match keep_file {
                    // systemd unloads stopped units it no longer needs. The unit file is
                    // still installed, so keep the row and show it as not loaded.
                    Some(file_state) => {
                        if let Some(row) = units.get_mut(&name) {
                            row.info = UnitInfo {
                                description: std::mem::take(&mut row.info.description),
                                ..UnitInfo::unloaded(name, file_state)
                            };
                            row.settled = Some(ActiveState::Inactive);
                        }
                    }
                    None => {
                        units.remove(&name);
                    }
                }
            }
            Event::JobNew { bus, id, unit } => {
                if let Some(row) = self.bus_mut(bus).units.get_mut(&unit) {
                    let own = row.own_pending || row.own_expected_job == Some(id);
                    row.job = Some(Job { id, own });
                    row.own_pending = false;
                }
            }
            Event::JobRemoved {
                bus,
                id,
                unit,
                result,
            } => {
                if let Some(row) = self.bus_mut(bus).units.get_mut(&unit) {
                    if let Some(job) = row.job.filter(|j| j.id == id) {
                        if job.own {
                            row.own_grace_until = Some(now + OWN_ACTION_GRACE);
                        }
                        row.job = None;
                    }
                    if row.own_expected_job == Some(id) {
                        row.own_expected_job = None;
                    }
                    if result != "done" {
                        row.error = Some(format!("Job {result}"));
                    }
                }
            }
            Event::ActionDone { bus, unit, job, .. } => {
                if let Some(row) = self.bus_mut(bus).units.get_mut(&unit) {
                    row.own_pending = false;
                    row.own_grace_until = Some(now + OWN_ACTION_GRACE);
                    if let Some(id) = job {
                        match &mut row.job {
                            Some(j) if j.id == id => j.own = true,
                            _ => row.own_expected_job = Some(id),
                        }
                    }
                }
            }
            Event::ActionFailed {
                bus,
                unit,
                action,
                error,
            } => {
                if let Some(row) = self.bus_mut(bus).units.get_mut(&unit) {
                    row.own_pending = false;
                    row.error = Some(format!("{action} failed: {error}"));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(name: &str, state: ActiveState) -> UnitInfo {
        UnitInfo {
            name: name.to_owned(),
            description: format!("{name} daemon"),
            load_state: "loaded".to_owned(),
            active_state: state,
            sub_state: state.as_str().to_owned(),
            unit_file_state: Some("enabled".to_owned()),
        }
    }

    fn state_change(name: &str, state: ActiveState) -> Event {
        Event::UnitChanged {
            bus: Bus::System,
            name: name.to_owned(),
            patch: UnitPatch {
                active_state: Some(state),
                ..Default::default()
            },
        }
    }

    fn model_with(units: Vec<UnitInfo>) -> Model {
        let mut m = Model::default();
        let t = m.apply(
            Event::Snapshot {
                bus: Bus::System,
                units,
            },
            Instant::now(),
        );
        assert!(t.is_empty(), "first snapshot must not report transitions");
        m
    }

    #[test]
    fn unexpected_failure_is_reported() {
        let mut m = model_with(vec![info("a.service", ActiveState::Active)]);
        let t = m.apply(
            state_change("a.service", ActiveState::Failed),
            Instant::now(),
        );
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].kind, TransitionKind::Failed);
        assert!(!t[0].initiated_here);
    }

    #[test]
    fn transient_states_are_skipped() {
        let mut m = model_with(vec![info("a.service", ActiveState::Active)]);
        let now = Instant::now();
        assert!(
            m.apply(state_change("a.service", ActiveState::Deactivating), now)
                .is_empty()
        );
        assert!(
            m.apply(state_change("a.service", ActiveState::Activating), now)
                .is_empty()
        );
        assert!(
            m.apply(state_change("a.service", ActiveState::Active), now)
                .is_empty()
        );
    }

    #[test]
    fn own_job_changes_are_marked() {
        let mut m = model_with(vec![info("a.service", ActiveState::Active)]);
        let now = Instant::now();
        m.mark_submitted(Bus::System, "a.service");
        m.apply(
            Event::JobNew {
                bus: Bus::System,
                id: 7,
                unit: "a.service".into(),
            },
            now,
        );
        let t = m.apply(state_change("a.service", ActiveState::Inactive), now);
        assert_eq!(t[0].kind, TransitionKind::Stopped);
        assert!(t[0].initiated_here);
        m.apply(
            Event::JobRemoved {
                bus: Bus::System,
                id: 7,
                unit: "a.service".into(),
                result: "done".into(),
            },
            now,
        );
        assert!(m.unit(Bus::System, "a.service").unwrap().job.is_none());
        assert!(m.unit(Bus::System, "a.service").unwrap().error.is_none());

        // Inside the grace window a late state change still counts as ours.
        let t = m.apply(
            state_change("a.service", ActiveState::Active),
            now + Duration::from_secs(1),
        );
        assert!(t[0].initiated_here);

        // After it, changes are unexpected again.
        let t = m.apply(
            state_change("a.service", ActiveState::Failed),
            now + OWN_ACTION_GRACE + Duration::from_secs(1),
        );
        assert!(!t[0].initiated_here);
    }

    #[test]
    fn reply_before_job_new_still_marks_job_as_own() {
        let mut m = model_with(vec![info("a.service", ActiveState::Inactive)]);
        let now = Instant::now();
        m.mark_submitted(Bus::System, "a.service");
        m.apply(
            Event::ActionDone {
                bus: Bus::System,
                unit: "a.service".into(),
                action: Action::Start,
                job: Some(9),
            },
            now,
        );
        m.apply(
            Event::JobNew {
                bus: Bus::System,
                id: 9,
                unit: "a.service".into(),
            },
            now,
        );
        assert!(m.unit(Bus::System, "a.service").unwrap().job.unwrap().own);
    }

    #[test]
    fn failed_job_sets_inline_error() {
        let mut m = model_with(vec![info("a.service", ActiveState::Inactive)]);
        let now = Instant::now();
        m.apply(
            Event::JobNew {
                bus: Bus::System,
                id: 1,
                unit: "a.service".into(),
            },
            now,
        );
        m.apply(
            Event::JobRemoved {
                bus: Bus::System,
                id: 1,
                unit: "a.service".into(),
                result: "timeout".into(),
            },
            now,
        );
        assert_eq!(
            m.unit(Bus::System, "a.service").unwrap().error.as_deref(),
            Some("Job timeout")
        );
    }

    #[test]
    fn removed_unit_with_file_becomes_not_loaded() {
        let mut m = model_with(vec![
            info("a.service", ActiveState::Inactive),
            UnitInfo {
                unit_file_state: None,
                ..info("transient.service", ActiveState::Inactive)
            },
        ]);
        let now = Instant::now();
        for name in ["a.service", "transient.service"] {
            m.apply(
                Event::UnitRemoved {
                    bus: Bus::System,
                    name: name.into(),
                },
                now,
            );
        }
        let a = m.unit(Bus::System, "a.service").unwrap();
        assert!(!a.info.is_loaded());
        assert_eq!(a.info.description, "a.service daemon");
        assert!(m.unit(Bus::System, "transient.service").is_none());
    }

    #[test]
    fn snapshot_after_reconnect_reports_missed_changes() {
        let mut m = model_with(vec![info("a.service", ActiveState::Active)]);
        let t = m.apply(
            Event::Snapshot {
                bus: Bus::System,
                units: vec![info("a.service", ActiveState::Failed)],
            },
            Instant::now(),
        );
        assert_eq!(t[0].kind, TransitionKind::Failed);
    }

    #[test]
    fn recovery_is_classified() {
        let mut m = model_with(vec![info("a.service", ActiveState::Failed)]);
        let t = m.apply(
            state_change("a.service", ActiveState::Active),
            Instant::now(),
        );
        assert_eq!(t[0].kind, TransitionKind::Recovered);
    }
}
