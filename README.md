# Watchtower

Watchtower is a desktop app for watching and controlling systemd services. It's written in Rust with [egui](https://github.com/emilk/egui) and talks to systemd over D-Bus with [zbus](https://github.com/dbus2/zbus).

<!-- Screenshot goes here: docs/screenshot.png, taken with `cargo run -- --demo`. -->

## Features

- Lists every service on the system bus and on your user bus. This includes installed unit files that systemd hasn't loaded, so you can enable a disabled service without leaving the app.
- Updates live from systemd's D-Bus signals instead of polling.
- Starts, stops, restarts, enables, disables and resets failed services. System services ask for your password through polkit, so Watchtower never runs as root. Stopping or disabling a system service asks for confirmation first.
- Shows a spinner while a job runs and an inline error when a job ends in `failed`, `timeout` or another result besides `done`.
- Pin services to a watchlist. Pinned services sit at the top of the table and send a desktop notification when they fail, stop or start unexpectedly. Changes you made from Watchtower don't notify, and repeats for the same service within 10 seconds are dropped.
- Shows the last 200 journal lines for the selected service, with an optional follow mode.
- Remembers the watchlist, the selected bus, the filters, the panel sizes and the theme between runs.

Notifications only arrive while Watchtower is running. Closing the window quits the app.

## Install

You need a Rust toolchain with edition 2024 support (Rust 1.85 or later).

```sh
cargo install --path .
watchtower
```

To try it without touching your real services, run the demo. It simulates systemd with a fixed set of services, and `flaky-worker.service` on the user bus fails and recovers every 30 seconds:

```sh
cargo run -- --demo
```

## Keyboard shortcuts

These work when no text field has focus.

| Key | Action |
| --- | --- |
| `/` | Focus the search box |
| `↑` `↓` | Move the selection |
| `S` | Start the selected service |
| `X` | Stop the selected service |
| `R` | Restart the selected service |
| `P` | Pin or unpin the selected service |
| `F5` | Re-list every service on the current bus |

## Journal permissions

Reading another service's system journal requires membership in the `systemd-journal` group (or `wheel` or `adm` on some distributions). Without it, the journal pane says so instead of showing an empty list.

```sh
sudo usermod -aG systemd-journal "$USER"
```

Log out and back in for the group change to apply.

## How it works

```
src/
├── main.rs           argument parsing and eframe startup
├── app.rs            panels, table, details pane, shortcuts, confirm dialog
├── model.rs          unit state and the reducer that applies backend events
├── notify.rs         which transitions notify, debounce, sending
├── journal.rs        journalctl subprocess for the details pane
└── backend/
    ├── mod.rs        Command and Event types, Backend trait
    ├── dbus.rs       the real backend, built on zbus
    └── fake.rs       simulated systemd for tests and --demo
```

The UI sends `Command`s to a backend and receives `Event`s over a channel. The D-Bus backend runs a supervisor thread per bus. Each one connects, installs a match rule for systemd's signals, calls `Subscribe()`, sends a full snapshot, then turns `UnitNew`, `UnitRemoved`, `JobNew`, `JobRemoved`, `Reloading` and `PropertiesChanged` into events. If the connection drops, it reconnects with exponential backoff, capped at 30 seconds, and the status bar shows the error. Each action runs on its own thread, so a polkit prompt doesn't block anything else.

`model.rs` is a pure reducer. It takes an event and the current time and returns the settled-state transitions it saw (active, inactive or failed). The app passes transitions for pinned services to the notifier. This keeps notification behaviour testable without a running systemd.

To tell your own actions apart from external changes, the model marks a service when you submit an action, then claims the job systemd creates for it. State changes during that job, and for 3 seconds after it, are flagged as initiated by Watchtower and don't notify.

## Development

```sh
cargo test                 # unit tests, using the fake backend
cargo test -- --ignored    # live tests against your real systemd
cargo clippy --all-targets -- -D warnings
```

The live tests only read state, apart from one that starts a transient `sleep 2` unit on your user bus with `systemd-run --user`.

Set `RUST_LOG=watchtower=debug` to see skipped signals and backend errors.
