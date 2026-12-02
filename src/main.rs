mod app;
mod backend;
mod journal;
mod model;
mod notify;

use eframe::egui;

const USAGE: &str = "\
Usage: watchtower [--demo]

Watch and control systemd services on the system and user bus.

Options:
  --demo    Use a simulated systemd instead of the real one
  -h, --help  Show this help
";

fn main() -> eframe::Result {
    env_logger::Builder::from_env(
        env_logger::Env::default().default_filter_or("warn,watchtower=info"),
    )
    .init();

    let mut demo = false;
    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "--demo" => demo = true,
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(());
            }
            other => {
                eprintln!("unknown argument: {other}\n\n{USAGE}");
                std::process::exit(2);
            }
        }
    }

    let title = if demo {
        "Watchtower (demo)"
    } else {
        "Watchtower"
    };
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title(title)
            .with_app_id("watchtower")
            .with_inner_size([1180.0, 760.0])
            .with_min_inner_size([720.0, 480.0]),
        ..Default::default()
    };
    // A separate storage name keeps the demo's watchlist apart from the real one.
    let storage_name = if demo {
        "watchtower-demo"
    } else {
        "watchtower"
    };
    eframe::run_native(
        storage_name,
        options,
        Box::new(move |cc| Ok(Box::new(app::WatchtowerApp::new(cc, demo)))),
    )
}
