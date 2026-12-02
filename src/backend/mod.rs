//! The boundary between the UI and systemd.
//!
//! The UI sends [`Command`]s through a [`Backend`] and receives [`Event`]s on a channel.
//! `dbus` talks to the real system and user managers. `fake` simulates them for tests
//! and `--demo`.

pub mod dbus;
pub mod fake;

use std::sync::Arc;
use std::sync::mpsc::Sender;

use crate::model::{Action, Bus, UnitInfo, UnitPatch};

#[derive(Clone, Debug, PartialEq)]
pub enum Command {
    /// Re-list every unit on the bus.
    Refresh(Bus),
    Act {
        bus: Bus,
        unit: String,
        action: Action,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    Connected(Bus),
    Disconnected {
        bus: Bus,
        error: String,
    },
    /// The full unit list for a bus. Replaces whatever the model had.
    Snapshot {
        bus: Bus,
        units: Vec<UnitInfo>,
    },
    /// Some properties changed. Creates the unit if the model doesn't know it yet.
    UnitChanged {
        bus: Bus,
        name: String,
        patch: UnitPatch,
    },
    UnitRemoved {
        bus: Bus,
        name: String,
    },
    JobNew {
        bus: Bus,
        id: u32,
        unit: String,
    },
    JobRemoved {
        bus: Bus,
        id: u32,
        unit: String,
        result: String,
    },
    /// The method call for an action returned. `job` is set for start, stop and restart.
    ActionDone {
        bus: Bus,
        unit: String,
        action: Action,
        job: Option<u32>,
    },
    ActionFailed {
        bus: Bus,
        unit: String,
        action: Action,
        error: String,
    },
}

pub trait Backend {
    fn send(&self, command: Command);
}

/// Where a backend delivers events. Each emit also wakes the UI so it repaints.
#[derive(Clone)]
pub struct EventSink {
    tx: Sender<Event>,
    wake: Arc<dyn Fn() + Send + Sync>,
}

impl EventSink {
    pub fn new(tx: Sender<Event>, wake: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            tx,
            wake: Arc::new(wake),
        }
    }

    /// Returns false once the receiving side is gone, so backend threads can exit.
    pub fn emit(&self, event: Event) -> bool {
        let ok = self.tx.send(event).is_ok();
        (self.wake)();
        ok
    }
}
