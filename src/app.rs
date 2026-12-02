//! The eframe app: side panel, unit table, details panel and status bar.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::time::Instant;

use eframe::egui::{
    self, Align, Button, Color32, Id, Key, Layout, Modal, Panel, RichText, ScrollArea, Sense,
    TextEdit, ThemePreference,
};
use egui_extras::{Column, TableBuilder};
use serde::{Deserialize, Serialize};

use crate::backend::dbus::DbusBackend;
use crate::backend::fake::{BROKEN_UNIT, FLAKY_UNIT, FakeBackend, FakeConfig};
use crate::backend::{Backend, Command, Event, EventSink};
use crate::journal::{self, Journal};
use crate::model::{Action, ActiveState, Bus, Connection, Model, UnitRow};
use crate::notify::{self, Notifier};

const SETTINGS_KEY: &str = "watchtower-settings";
const ROW_HEIGHT: f32 = 22.0;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
enum StateFilter {
    #[default]
    All,
    Active,
    Failed,
    Inactive,
}

impl StateFilter {
    const ALL: [StateFilter; 4] = [Self::All, Self::Active, Self::Failed, Self::Inactive];

    fn label(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Active => "Active",
            Self::Failed => "Failed",
            Self::Inactive => "Inactive",
        }
    }

    fn matches(self, state: ActiveState) -> bool {
        use ActiveState::*;
        match self {
            Self::All => true,
            Self::Active => matches!(state, Active | Reloading | Activating | Refreshing),
            Self::Failed => state == Failed,
            Self::Inactive => matches!(state, Inactive | Deactivating | Maintenance | Unknown),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
enum ThemeChoice {
    #[default]
    System,
    Light,
    Dark,
}

impl ThemeChoice {
    const ALL: [ThemeChoice; 3] = [Self::System, Self::Light, Self::Dark];

    fn label(self) -> &'static str {
        match self {
            Self::System => "System",
            Self::Light => "Light",
            Self::Dark => "Dark",
        }
    }

    fn preference(self) -> ThemePreference {
        match self {
            Self::System => ThemePreference::System,
            Self::Light => ThemePreference::Light,
            Self::Dark => ThemePreference::Dark,
        }
    }
}

/// Everything that survives a restart. Panel sizes are kept by egui's own memory.
#[derive(Debug, Serialize, Deserialize)]
#[serde(default)]
struct Settings {
    bus: Bus,
    watchlist: BTreeSet<(Bus, String)>,
    filter: StateFilter,
    show_unloaded: bool,
    search: String,
    theme: ThemeChoice,
    follow_journal: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            bus: Bus::System,
            watchlist: BTreeSet::new(),
            filter: StateFilter::All,
            show_unloaded: true,
            search: String::new(),
            theme: ThemeChoice::System,
            follow_journal: false,
        }
    }
}

impl Settings {
    /// The demo starts with a few pinned units so notifications show up right away.
    fn demo() -> Self {
        let pinned = [
            (Bus::System, "nginx.service"),
            (Bus::System, "postgresql.service"),
            (Bus::System, BROKEN_UNIT),
            (Bus::User, FLAKY_UNIT),
            (Bus::User, "syncthing.service"),
        ];
        Self {
            watchlist: pinned
                .into_iter()
                .map(|(bus, name)| (bus, name.to_owned()))
                .collect(),
            ..Self::default()
        }
    }

    fn is_pinned(&self, bus: Bus, unit: &str) -> bool {
        self.watchlist.contains(&(bus, unit.to_owned()))
    }

    fn toggle_pin(&mut self, bus: Bus, unit: &str) {
        let key = (bus, unit.to_owned());
        if !self.watchlist.remove(&key) {
            self.watchlist.insert(key);
        }
    }
}

/// An action waiting for the user to confirm it in the modal.
#[derive(Clone, Debug)]
struct PendingAction {
    bus: Bus,
    unit: String,
    action: Action,
}

pub struct WatchtowerApp {
    backend: Box<dyn Backend>,
    events: Receiver<Event>,
    model: Model,
    notifier: Notifier,
    settings: Settings,
    selected: Option<String>,
    confirm: Option<PendingAction>,
    journal: Option<Journal>,
    demo: bool,
    wake: journal::Wake,
    focus_search: bool,
    scroll_to_selected: bool,
}

impl WatchtowerApp {
    pub fn new(cc: &eframe::CreationContext<'_>, demo: bool) -> Self {
        let settings = cc
            .storage
            .and_then(|s| eframe::get_value(s, SETTINGS_KEY))
            .unwrap_or_else(|| {
                if demo {
                    Settings::demo()
                } else {
                    Settings::default()
                }
            });
        cc.egui_ctx.set_theme(settings.theme.preference());

        let ctx = cc.egui_ctx.clone();
        let wake: journal::Wake = Arc::new(move || ctx.request_repaint());
        let (tx, events) = mpsc::channel();
        let sink = {
            let wake = wake.clone();
            EventSink::new(tx, move || wake())
        };
        let backend: Box<dyn Backend> = if demo {
            Box::new(FakeBackend::spawn(sink, FakeConfig::demo()))
        } else {
            Box::new(DbusBackend::spawn(sink))
        };

        Self {
            backend,
            events,
            model: Model::default(),
            notifier: Notifier::default(),
            settings,
            selected: None,
            confirm: None,
            journal: None,
            demo,
            wake,
            focus_search: false,
            scroll_to_selected: false,
        }
    }

    fn drain_events(&mut self) {
        let now = Instant::now();
        while let Ok(event) = self.events.try_recv() {
            for transition in self.model.apply(event, now) {
                if self.settings.is_pinned(transition.bus, &transition.unit)
                    && self.notifier.should_notify(&transition, now)
                {
                    notify::send(&transition);
                }
            }
        }
    }

    /// Names of the units the table shows, pinned units first.
    fn visible_units(&self) -> Vec<String> {
        let bus = self.settings.bus;
        let needle = self.settings.search.to_lowercase();
        let (mut pinned, mut rest): (Vec<_>, Vec<_>) = self
            .model
            .bus(bus)
            .units
            .values()
            .filter(|row| self.settings.show_unloaded || row.info.is_loaded())
            .filter(|row| self.settings.filter.matches(row.info.active_state))
            .filter(|row| {
                needle.is_empty()
                    || row.info.name.to_lowercase().contains(&needle)
                    || row.info.description.to_lowercase().contains(&needle)
            })
            .map(|row| row.info.name.clone())
            .partition(|name| self.settings.is_pinned(bus, name));
        pinned.append(&mut rest);
        pinned
    }

    fn selected_row(&self) -> Option<&UnitRow> {
        self.model
            .unit(self.settings.bus, self.selected.as_deref()?)
    }

    fn request(&mut self, bus: Bus, unit: String, action: Action) {
        if bus == Bus::System && action.is_destructive() {
            self.confirm = Some(PendingAction { bus, unit, action });
        } else {
            self.submit(bus, unit, action);
        }
    }

    fn submit(&mut self, bus: Bus, unit: String, action: Action) {
        self.model.mark_submitted(bus, &unit);
        self.backend.send(Command::Act { bus, unit, action });
    }

    fn handle_shortcuts(&mut self, ctx: &egui::Context, visible: &[String]) {
        if self.confirm.is_some() || ctx.egui_wants_keyboard_input() {
            return;
        }
        let pressed = |key| ctx.input(|i| i.key_pressed(key));
        if pressed(Key::Slash) {
            self.focus_search = true;
        }
        if pressed(Key::F5) {
            self.backend.send(Command::Refresh(self.settings.bus));
        }
        let step = match (pressed(Key::ArrowDown), pressed(Key::ArrowUp)) {
            (true, false) => Some(1isize),
            (false, true) => Some(-1),
            _ => None,
        };
        if let Some(step) = step
            && !visible.is_empty()
        {
            let current = self
                .selected
                .as_ref()
                .and_then(|s| visible.iter().position(|n| n == s));
            let next = match current {
                Some(i) => (i as isize + step).clamp(0, visible.len() as isize - 1) as usize,
                None => 0,
            };
            self.selected = Some(visible[next].clone());
            self.scroll_to_selected = true;
        }

        let Some(unit) = self.selected.clone() else {
            return;
        };
        let bus = self.settings.bus;
        if pressed(Key::P) {
            self.settings.toggle_pin(bus, &unit);
        }
        let busy = self.selected_row().is_none_or(|r| r.job.is_some());
        for (key, action) in [
            (Key::S, Action::Start),
            (Key::X, Action::Stop),
            (Key::R, Action::Restart),
        ] {
            if pressed(key) && !busy {
                self.request(bus, unit.clone(), action);
            }
        }
    }

    /// Opens, reopens or closes the journal reader to match the selection.
    fn sync_journal(&mut self) {
        let bus = self.settings.bus;
        match self.selected.clone() {
            Some(unit) if self.selected_row().is_some() => {
                let current = self.journal.as_ref().is_some_and(|j| {
                    j.is_for(bus, &unit) && j.follow == self.settings.follow_journal
                });
                if !current {
                    self.open_journal(bus, &unit);
                }
            }
            _ => self.journal = None,
        }
        if let Some(journal) = &mut self.journal {
            journal.poll();
        }
    }

    fn open_journal(&mut self, bus: Bus, unit: &str) {
        // Drop the old reader first so its journalctl process is killed.
        self.journal = None;
        self.journal = Some(Journal::open(
            bus,
            unit,
            self.settings.follow_journal,
            self.demo,
            self.wake.clone(),
        ));
    }

    fn status_bar(&mut self, ui: &mut egui::Ui, shown: usize) {
        Panel::bottom("status").show(ui, |ui| {
            ui.horizontal(|ui| {
                for bus in Bus::ALL {
                    let (color, text) = match &self.model.bus(bus).connection {
                        Connection::Connecting => (amber(ui), "connecting".to_owned()),
                        Connection::Connected => (green(ui), "connected".to_owned()),
                        Connection::Disconnected(e) => (red(ui), format!("{e}, retrying")),
                    };
                    status_dot(ui, color);
                    ui.label(format!("{} bus: {text}", bus.label()));
                    ui.add_space(12.0);
                }
                if self.demo {
                    ui.label(RichText::new("Demo mode").strong().color(amber(ui)));
                }
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.label(format!("{shown} services shown"));
                });
            });
        });
    }

    fn sidebar(&mut self, ui: &mut egui::Ui) {
        Panel::left("sidebar")
            .resizable(true)
            .default_size(220.0)
            .show(ui, |ui| {
                ui.add_space(6.0);
                ui.heading("Watchtower");
                ui.add_space(8.0);

                ui.label(RichText::new("Bus").small().weak());
                for bus in Bus::ALL {
                    let failed = self
                        .model
                        .bus(bus)
                        .units
                        .values()
                        .filter(|r| r.info.active_state == ActiveState::Failed)
                        .count();
                    let mut text = RichText::new(bus.label());
                    if failed > 0 {
                        text = RichText::new(format!("{}  ({failed} failed)", bus.label()));
                    }
                    if ui
                        .selectable_value(&mut self.settings.bus, bus, text)
                        .changed()
                    {
                        self.selected = None;
                    }
                }

                ui.separator();
                let search = ui.add(
                    TextEdit::singleline(&mut self.settings.search)
                        .hint_text("Search  ( / )")
                        .desired_width(f32::INFINITY),
                );
                if self.focus_search {
                    search.request_focus();
                    self.focus_search = false;
                }

                ui.add_space(6.0);
                ui.label(RichText::new("State").small().weak());
                ui.horizontal_wrapped(|ui| {
                    for filter in StateFilter::ALL {
                        ui.selectable_value(&mut self.settings.filter, filter, filter.label());
                    }
                });
                ui.checkbox(&mut self.settings.show_unloaded, "Show unloaded unit files");

                ui.separator();
                ui.label(RichText::new("Theme").small().weak());
                ui.horizontal(|ui| {
                    for theme in ThemeChoice::ALL {
                        if ui
                            .selectable_value(&mut self.settings.theme, theme, theme.label())
                            .changed()
                        {
                            ui.ctx().set_theme(theme.preference());
                        }
                    }
                });

                ui.with_layout(Layout::bottom_up(Align::Min), |ui| {
                    ui.label(
                        RichText::new(
                            "Arrow keys select. S start, X stop, R restart, P pin, F5 refresh.",
                        )
                        .small()
                        .weak(),
                    );
                });
            });
    }

    fn details(&mut self, ui: &mut egui::Ui) {
        let Some(row) = self.selected_row().cloned() else {
            return;
        };
        let bus = self.settings.bus;
        let name = row.info.name.clone();
        let mut requested = None;
        let mut toggle_pin = false;
        let mut reload_journal = false;

        Panel::bottom("details")
            .resizable(true)
            .default_size(320.0)
            .min_size(140.0)
            .show(ui, |ui| {
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    status_dot(ui, state_color(ui, row.info.active_state));
                    ui.heading(&name);
                    let pinned = self.settings.is_pinned(bus, &name);
                    let label = if pinned { "Unpin" } else { "Pin" };
                    if ui
                        .button(label)
                        .on_hover_text("Pinned units sit at the top and send notifications (P)")
                        .clicked()
                    {
                        toggle_pin = true;
                    }
                });
                if !row.info.description.is_empty() {
                    ui.label(&row.info.description);
                }
                ui.add_space(4.0);

                egui::Grid::new("unit-properties")
                    .num_columns(2)
                    .spacing([16.0, 2.0])
                    .show(ui, |ui| {
                        ui.label(RichText::new("Load").weak());
                        ui.label(&row.info.load_state);
                        ui.end_row();
                        ui.label(RichText::new("Active").weak());
                        ui.colored_label(
                            state_color(ui, row.info.active_state),
                            format!("{} ({})", row.info.active_state, row.info.sub_state),
                        );
                        ui.end_row();
                        ui.label(RichText::new("Unit file").weak());
                        ui.label(row.info.unit_file_state.as_deref().unwrap_or("none"));
                        ui.end_row();
                    });

                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    let busy = row.job.is_some();
                    let state = row.info.active_state;
                    let running = !matches!(state, ActiveState::Inactive | ActiveState::Failed);
                    let toggle = if row.info.is_enabled() {
                        Action::Disable
                    } else {
                        Action::Enable
                    };
                    let buttons = [
                        (Action::Start, !running, "S"),
                        (Action::Stop, running, "X"),
                        (Action::Restart, true, "R"),
                        (toggle, row.info.can_toggle_enabled(), ""),
                        (Action::ResetFailed, state == ActiveState::Failed, ""),
                    ];
                    for (action, enabled, key) in buttons {
                        let button = ui.add_enabled(!busy && enabled, Button::new(action.label()));
                        let button = if key.is_empty() {
                            button
                        } else {
                            button.on_hover_text(format!("Shortcut: {key}"))
                        };
                        if button.clicked() {
                            requested = Some(action);
                        }
                    }
                    if let Some(job) = row.job {
                        ui.spinner();
                        ui.label(format!("Job {} running", job.id));
                    }
                });
                if let Some(error) = &row.error {
                    ui.colored_label(red(ui), error);
                }

                ui.separator();
                ui.horizontal(|ui| {
                    ui.strong("Journal");
                    ui.checkbox(&mut self.settings.follow_journal, "Follow");
                    if ui.button("Reload").clicked() {
                        reload_journal = true;
                    }
                });
                self.journal_view(ui);
            });

        if toggle_pin {
            self.settings.toggle_pin(bus, &name);
        }
        if reload_journal {
            self.open_journal(bus, &name);
        }
        if let Some(action) = requested {
            self.request(bus, name, action);
        }
    }

    fn journal_view(&self, ui: &mut egui::Ui) {
        let Some(journal) = &self.journal else {
            return;
        };
        match &journal.status {
            journal::Status::Loading if journal.lines.is_empty() => {
                ui.spinner();
            }
            journal::Status::NoPermission => {
                ui.colored_label(
                    amber(ui),
                    "No permission to read the system journal. \
                     Add your user to the systemd-journal group.",
                );
            }
            journal::Status::Error(e) if journal.lines.is_empty() => {
                ui.colored_label(red(ui), e);
            }
            _ if journal.lines.is_empty() => {
                ui.label(RichText::new("No journal entries.").weak());
            }
            _ => {
                let line_height = ui.text_style_height(&egui::TextStyle::Monospace);
                ScrollArea::both()
                    .auto_shrink(false)
                    .stick_to_bottom(true)
                    .show_rows(ui, line_height, journal.lines.len(), |ui, range| {
                        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Extend);
                        for line in &journal.lines[range] {
                            ui.label(RichText::new(line).monospace());
                        }
                    });
            }
        }
    }

    fn unit_table(&mut self, ui: &mut egui::Ui, visible: &[String]) {
        let bus = self.settings.bus;
        let state = self.model.bus(bus);
        if !state.loaded {
            ui.centered_and_justified(|ui| match &state.connection {
                Connection::Disconnected(e) => {
                    ui.colored_label(red(ui), format!("Can't reach systemd: {e}"));
                }
                _ => {
                    ui.spinner();
                }
            });
            return;
        }
        if visible.is_empty() {
            ui.centered_and_justified(|ui| {
                ui.label(RichText::new("No services match the current filters.").weak());
            });
            return;
        }

        let mut clicked = None;
        let mut pin = None;
        let selected = self.selected.clone();
        let scroll_row = self
            .scroll_to_selected
            .then(|| {
                selected
                    .as_ref()
                    .and_then(|s| visible.iter().position(|n| n == s))
            })
            .flatten();
        self.scroll_to_selected = false;

        let mut table = TableBuilder::new(ui)
            .striped(true)
            .resizable(true)
            .sense(Sense::click())
            .cell_layout(Layout::left_to_right(Align::Center))
            .column(Column::exact(14.0))
            .column(Column::exact(22.0))
            .column(Column::initial(260.0).at_least(120.0).clip(true))
            .column(Column::initial(170.0).at_least(80.0).clip(true))
            .column(Column::initial(90.0).at_least(60.0))
            .column(Column::remainder().clip(true))
            .min_scrolled_height(0.0);
        if let Some(row) = scroll_row {
            table = table.scroll_to_row(row, None);
        }

        table
            .header(ROW_HEIGHT, |mut header| {
                header.col(|_| {});
                header.col(|_| {});
                header.col(|ui| {
                    ui.strong("Unit");
                });
                header.col(|ui| {
                    ui.strong("State");
                });
                header.col(|ui| {
                    ui.strong("Unit file");
                });
                header.col(|ui| {
                    ui.strong("Description");
                });
            })
            .body(|body| {
                body.rows(ROW_HEIGHT, visible.len(), |mut table_row| {
                    let name = &visible[table_row.index()];
                    let Some(row) = self.model.unit(bus, name) else {
                        return;
                    };
                    let info = &row.info;
                    table_row.set_selected(selected.as_ref() == Some(name));

                    table_row.col(|ui| status_dot(ui, state_color(ui, info.active_state)));
                    table_row.col(|ui| {
                        let pinned = self.settings.is_pinned(bus, name);
                        let star = if pinned { "★" } else { "☆" };
                        let text = if pinned {
                            RichText::new(star).color(amber(ui))
                        } else {
                            RichText::new(star).weak()
                        };
                        if ui
                            .add(Button::new(text).frame(false))
                            .on_hover_text("Pin to the watchlist")
                            .clicked()
                        {
                            pin = Some(name.clone());
                        }
                    });
                    table_row.col(|ui| {
                        if row.job.is_some() {
                            ui.spinner();
                        }
                        let text = RichText::new(name);
                        ui.label(if info.is_loaded() { text } else { text.weak() });
                    });
                    table_row.col(|ui| {
                        ui.colored_label(
                            state_color(ui, info.active_state),
                            format!("{} ({})", info.active_state, info.sub_state),
                        );
                    });
                    table_row.col(|ui| {
                        let file_state = info.unit_file_state.as_deref().unwrap_or("");
                        ui.label(RichText::new(file_state).weak());
                    });
                    table_row.col(|ui| {
                        ui.label(&info.description);
                    });
                    if table_row.response().clicked() {
                        clicked = Some(name.clone());
                    }
                });
            });

        if let Some(name) = pin {
            self.settings.toggle_pin(bus, &name);
        }
        if let Some(name) = clicked {
            self.selected = Some(name);
        }
    }

    fn confirm_dialog(&mut self, ctx: &egui::Context) {
        let Some(pending) = self.confirm.clone() else {
            return;
        };
        let mut decision = None;
        let response = Modal::new(Id::unique("confirm-action")).show(ctx, |ui| {
            ui.set_width(380.0);
            ui.heading(format!("{} {}?", pending.action, pending.unit));
            ui.add_space(4.0);
            ui.label("This is a system service. Other services or users may depend on it.");
            ui.add_space(8.0);
            ui.horizontal(|ui| {
                if ui.button(pending.action.label()).clicked() {
                    decision = Some(true);
                }
                if ui.button("Cancel").clicked() {
                    decision = Some(false);
                }
            });
        });
        if response.should_close() && decision.is_none() {
            decision = Some(false);
        }
        if let Some(confirmed) = decision {
            self.confirm = None;
            if confirmed {
                self.submit(pending.bus, pending.unit, pending.action);
            }
        }
    }
}

impl eframe::App for WatchtowerApp {
    /// Runs even while the window is hidden, so pinned units still notify.
    fn logic(&mut self, _ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.drain_events();
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        let visible = self.visible_units();
        self.handle_shortcuts(&ctx, &visible);
        self.sync_journal();

        self.status_bar(ui, visible.len());
        self.sidebar(ui);
        self.details(ui);
        egui::CentralPanel::default_margins().show(ui, |ui| self.unit_table(ui, &visible));
        self.confirm_dialog(&ctx);
    }

    fn save(&mut self, storage: &mut dyn eframe::Storage) {
        eframe::set_value(storage, SETTINGS_KEY, &self.settings);
    }
}

fn status_dot(ui: &mut egui::Ui, color: Color32) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(10.0, 10.0), Sense::hover());
    ui.painter().circle_filled(rect.center(), 4.5, color);
}

fn state_color(ui: &egui::Ui, state: ActiveState) -> Color32 {
    use ActiveState::*;
    match state {
        Active => green(ui),
        Failed => red(ui),
        Activating | Deactivating | Reloading | Refreshing => amber(ui),
        Inactive | Maintenance | Unknown => ui.visuals().weak_text_color(),
    }
}

fn green(ui: &egui::Ui) -> Color32 {
    if ui.visuals().dark_mode {
        Color32::from_rgb(92, 200, 120)
    } else {
        Color32::from_rgb(30, 130, 60)
    }
}

fn red(ui: &egui::Ui) -> Color32 {
    if ui.visuals().dark_mode {
        Color32::from_rgb(240, 100, 100)
    } else {
        Color32::from_rgb(190, 30, 30)
    }
}

fn amber(ui: &egui::Ui) -> Color32 {
    if ui.visuals().dark_mode {
        Color32::from_rgb(235, 180, 70)
    } else {
        Color32::from_rgb(170, 110, 0)
    }
}
