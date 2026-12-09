#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
mod b2;
mod history;
mod model;
mod net;
mod render;
mod secrets;
mod ui;
mod worker;

fn main() {
    let smoke = std::env::args().any(|arg| arg == "--smoke-test");
    let temporary = smoke.then(|| tempfile::tempdir().expect("temporary smoke-test storage"));
    let directory = if let Some(temp) = &temporary {
        temp.path().to_owned()
    } else {
        directories::ProjectDirs::from("", "", "TempShare")
            .expect("user storage directory")
            .data_local_dir()
            .to_owned()
    };
    let storage = history::Store::open(directory);
    if let Err(error) = ui::run(storage, smoke) {
        eprintln!("TempShare error: {error}");
        std::process::exit(1);
    }
}
