use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::exit,
    sync::Arc,
};

use clap::Parser;
use crossterm::{
    event::{self, DisableMouseCapture, EnableMouseCapture, Event, KeyEvent, KeyEventKind},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use directories::ProjectDirs;
use poststation::{
    api,
    app::MainWindow,
    cli::Cli,
    concierge::{self, manage_queue},
    connections,
    state::Devices,
    stopper::{self, Stopper},
    tracing::DbLayer,
    ui::{JustQuit, Outcome, Window},
    RUNTIME,
};
use ratatui::prelude::*;
use std::{
    error::Error,
    io,
    time::{Duration, Instant},
};
use tracing::Level;
use tracing_subscriber::{layer::SubscriberExt, EnvFilter, Layer, Registry};

fn main() {
    RUNTIME.block_on(inner_main());
}

fn prep_config(path: Option<PathBuf>, data_dir: &Path) -> poststation::config::internal::Config {
    let f_path;

    let file_str = if let Some(pb) = path {
        // If the user provided a path, respect that
        match fs::read_to_string(&pb) {
            Ok(f) => {
                f_path = pb;
                f
            }
            Err(e) => {
                eprintln!("Error opening specified config file:");
                eprintln!("  {pb:?}");
                eprintln!("Error:");
                eprintln!("  '{e:?}'");
                eprintln!("Please check the path, or omit '--config-path' to use the default");
                exit(-1);
            }
        }
    } else {
        // No provided file, does the default location exist?
        let mut default_cfg_path = PathBuf::from(data_dir);
        default_cfg_path.push("poststation-config.toml");
        f_path = default_cfg_path.clone();
        match fs::read_to_string(&default_cfg_path) {
            Ok(f) => f,
            Err(_e) => {
                eprintln!("===========================================");
                eprintln!("Configuration file does not exist.");
                eprintln!("Creating default at the following location:");
                eprintln!("  {default_cfg_path:?}");
                let default = poststation::config::file::default_config_str();
                if let Err(e) = fs::create_dir_all(data_dir) {
                    eprintln!("Error creating default config file path:");
                    eprintln!("  {data_dir:?}");
                    eprintln!("Error:");
                    eprintln!("  '{e:?}'");
                    eprintln!("Please check permissions, or provide '--config-path' to override the default");
                    eprintln!("===========================================");
                    exit(-1);
                }
                let file = match File::create_new(&default_cfg_path) {
                    Ok(f) => f,
                    Err(e) => {
                        eprintln!("Error creating default config file:");
                        eprintln!("  {default_cfg_path:?}");
                        eprintln!("Error:");
                        eprintln!("  '{e:?}'");
                        eprintln!("Please remove the existing file, check permissions, or provide '--config-path' to override the default");
                        eprintln!("===========================================");
                        exit(-1);
                    }
                };
                if let Err(e) = write_all_flush_close(file, default.as_bytes()) {
                    eprintln!("Error writing default config file:");
                    eprintln!("  {default_cfg_path:?}");
                    eprintln!("Error:");
                    eprintln!("  '{e:?}'");
                    eprintln!("Please remove the existing file, check permissions, or provide '--config-path' to override the default");
                    eprintln!("===========================================");
                    exit(-1);
                }
                eprintln!("Created!");
                eprintln!("===========================================");
                default
            }
        }
    };

    let deser = toml::from_str::<poststation::config::file::Config>(&file_str);
    let deser = match deser {
        Ok(d) => d,
        Err(e) => {
            eprintln!("Error loading config file:");
            eprintln!("  {f_path:?}");
            eprintln!("Error loading configuration file:");
            eprintln!("{e:#?}");
            eprintln!("Please check the syntax of the file.");
            exit(-1);
        }
    };
    match deser.validate() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Error loading config file:");
            eprintln!("  {f_path:?}");
            eprintln!("Error loading configuration file:");
            eprintln!("  {e}");
            eprintln!("Please check the syntax of the file.");
            exit(-1);
        }
    }
}

fn write_all_flush_close(mut f: File, data: &[u8]) -> io::Result<()> {
    f.write_all(data)?;
    f.flush()?;
    Ok(())
}

async fn inner_main() {
    let cli = Cli::parse();
    let dirs = ProjectDirs::from("com.onevariable", "onevariable", "poststation").unwrap();
    let data_dir = dirs.data_dir();
    let config = prep_config(cli.config_path, data_dir);

    let mut db_path = data_dir.to_path_buf();
    db_path.push("db");

    let devices = Devices::new(&db_path, config.storage, config.devices);
    let db_layer = DbLayer::new(devices.clone(), Level::DEBUG);
    {
        let (pem, _cert, _kp) = devices.check_create_certs();
        let mut pem_path = PathBuf::from(data_dir);
        pem_path.push("ca-cert.pem");
        let mut file = File::create(pem_path).unwrap();
        file.write_all(pem.as_bytes()).unwrap();
        file.flush().unwrap();
    }

    if cli.headless {
        let fmt_layer =
            tracing_subscriber::fmt::Layer::default().with_filter(EnvFilter::from_default_env());
        let subscriber = Registry::default().with(fmt_layer).with(db_layer);
        tracing::subscriber::set_global_default(subscriber).unwrap();
        tracing::info!("Starting headless mode");
    } else {
        let subscriber = Registry::default().with(db_layer);
        tracing::subscriber::set_global_default(subscriber).unwrap();
    };

    let ui = if !cli.headless {
        // NOTE: This does NOT use `stopper::spawn` because I don't have a
        // blocking version. It checks the stopper flag periodically internally
        // as part of the blocking runloop
        Some(tokio::task::spawn_blocking({
            let devices = devices.clone();
            move || ui_main(devices).map_err(drop)
        }))
    } else {
        None
    };
    let (mtx, mrx) = manage_queue();

    stopper::spawn(concierge::manage_task(devices.clone(), mrx, mtx.clone()));
    stopper::spawn(api::postsock::serve(config.apis.sdk, devices.clone()));
    if let Some(cfg) = config.apis.http {
        stopper::spawn(api::rest::serve(cfg, devices.clone()));
    }
    let sim = cli.simulator_devices.map(|ct| {
        stopper::spawn(connections::sim::device_manager(
            devices.clone(),
            ct,
            mtx.clone(),
        ))
    });
    let sim2 = cli.interface_testers.map(|ct| {
        stopper::spawn(connections::sim2::device_manager(
            devices.clone(),
            ct,
            mtx.clone(),
        ))
    });
    let usb = stopper::spawn(connections::usb::device_manager(devices.clone(), mtx));
    // devices.printdump_traces();
    if let Some(ui) = ui {
        ui.await.unwrap().unwrap();
        Stopper::new_globo().stop();
    }

    if let Some(sim) = sim {
        let _ = sim.await;
    }
    if let Some(sim) = sim2 {
        let _ = sim.await;
    }
    let _ = usb.await;
}

fn ui_main(devices: Arc<Devices>) -> Result<(), Box<dyn Error>> {
    run(Duration::from_millis(32), devices)?;
    Ok(())
}

pub fn run(tick_rate: Duration, devices: Arc<Devices>) -> Result<(), Box<dyn Error>> {
    // setup terminal
    enable_raw_mode()?;
    execute!(io::stdout(), EnterAlternateScreen, EnableMouseCapture)?;

    // We do this in a thread so a panic doesn't take down the whole app
    // and leave us in alternate mode
    let resres = std::thread::spawn(move || {
        let backend = CrosstermBackend::new(io::stdout());
        let mut terminal = Terminal::new(backend)?;
        run_app(&mut terminal, devices, tick_rate)
    })
    .join();

    // restore terminal
    let backend = CrosstermBackend::new(io::stdout());
    let mut terminal = Terminal::new(backend)?;
    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        DisableMouseCapture
    )?;
    terminal.show_cursor()?;

    match resres {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => println!("{e:?}"),
        Err(_) => println!("App Panicked"),
    }

    Ok(())
}

fn run_app<B: Backend>(
    terminal: &mut Terminal<B>,
    devices: Arc<Devices>,
    tick_rate: Duration,
) -> io::Result<()> {
    // get stopper
    let stopper = stopper::Stopper::new_globo();
    let mut last_tick = Instant::now();
    let mut window = MainWindow::new(devices);

    loop {
        if stopper.is_stopped() {
            return Ok(());
        }

        terminal.draw(|frame| {
            let area = frame.size();
            window.render(frame, area);
        })?;

        let timeout = tick_rate.saturating_sub(last_tick.elapsed());
        if crossterm::event::poll(timeout)? {
            let r = event::read()?;
            if let Event::Key(KeyEvent {
                code,
                kind: KeyEventKind::Press,
                ..
            }) = r
            {
                if window.on_key(code) == Outcome::Terminate(JustQuit) {
                    return Ok(());
                }
            }
        }
        if last_tick.elapsed() >= tick_rate {
            if window.on_tick() == Outcome::Terminate(JustQuit) {
                return Ok(());
            }
            last_tick = Instant::now();
        }
    }
}
