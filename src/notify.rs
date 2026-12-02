//! Decides which transitions become desktop notifications, and sends them.

use std::collections::HashMap;
use std::thread;
use std::time::{Duration, Instant};

use crate::model::{Bus, Transition, TransitionKind};

/// Repeat notifications for one unit inside this window are dropped.
pub const DEBOUNCE: Duration = Duration::from_secs(10);

#[derive(Debug, Default)]
pub struct Notifier {
    last_sent: HashMap<(Bus, String), Instant>,
}

impl Notifier {
    /// Returns true if `transition` should produce a notification, and records it if so.
    /// The caller has already checked that the unit is on the watchlist.
    pub fn should_notify(&mut self, transition: &Transition, now: Instant) -> bool {
        if transition.initiated_here {
            return false;
        }
        let key = (transition.bus, transition.unit.clone());
        if let Some(last) = self.last_sent.get(&key)
            && now.duration_since(*last) < DEBOUNCE
        {
            return false;
        }
        self.last_sent.insert(key, now);
        true
    }
}

pub fn message(transition: &Transition) -> (String, String) {
    let unit = &transition.unit;
    let bus = transition.bus.label().to_lowercase();
    let summary = match transition.kind {
        TransitionKind::Failed => format!("{unit} failed"),
        TransitionKind::Stopped => format!("{unit} stopped"),
        TransitionKind::Started => format!("{unit} started"),
        TransitionKind::Recovered => format!("{unit} recovered"),
    };
    let body = format!("On the {bus} bus. Sub-state: {}.", transition.sub_state);
    (summary, body)
}

/// Sends the notification on a short-lived thread, since `show()` blocks on D-Bus.
pub fn send(transition: &Transition) {
    let (summary, body) = message(transition);
    let (icon, urgency) = match transition.kind {
        TransitionKind::Failed => ("dialog-error", notify_rust::Urgency::Critical),
        TransitionKind::Stopped => ("dialog-warning", notify_rust::Urgency::Normal),
        TransitionKind::Started | TransitionKind::Recovered => {
            ("dialog-information", notify_rust::Urgency::Low)
        }
    };
    thread::spawn(move || {
        let result = notify_rust::Notification::new()
            .appname("Watchtower")
            .summary(&summary)
            .body(&body)
            .icon(icon)
            .urgency(urgency)
            .show();
        if let Err(e) = result {
            log::warn!("desktop notification failed: {e}");
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(unit: &str, initiated_here: bool) -> Transition {
        Transition {
            bus: Bus::System,
            unit: unit.to_owned(),
            kind: TransitionKind::Failed,
            sub_state: "failed".to_owned(),
            initiated_here,
        }
    }

    #[test]
    fn own_actions_never_notify() {
        let mut n = Notifier::default();
        assert!(!n.should_notify(&failed("a.service", true), Instant::now()));
    }

    #[test]
    fn repeats_inside_window_are_dropped_per_unit() {
        let mut n = Notifier::default();
        let t0 = Instant::now();
        assert!(n.should_notify(&failed("a.service", false), t0));
        assert!(!n.should_notify(&failed("a.service", false), t0 + Duration::from_secs(5)));
        assert!(n.should_notify(&failed("b.service", false), t0 + Duration::from_secs(5)));
        assert!(n.should_notify(&failed("a.service", false), t0 + DEBOUNCE));
    }

    #[test]
    fn message_names_unit_and_bus() {
        let (summary, body) = message(&failed("nginx.service", false));
        assert_eq!(summary, "nginx.service failed");
        assert_eq!(body, "On the system bus. Sub-state: failed.");
    }
}
