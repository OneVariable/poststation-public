use std::path::PathBuf;

use clap::{command, Parser};

#[derive(Parser)]
#[command(version, about, long_about = None)]
pub struct Cli {
    /// How many virtual simulator devices to spawn. Defaults to zero.
    #[arg(long, value_name = "SIM_DEVICES")]
    pub simulator_devices: Option<u8>,

    /// How many virtual simulator devices to spawn. Defaults to zero.
    #[arg(long, value_name = "INTERFACE_TEST_DEVICES")]
    pub interface_testers: Option<u8>,

    /// Run the device in headless mode, instead of launching the TUI.
    #[arg(long)]
    pub headless: bool,

    #[arg(long)]
    pub config_path: Option<PathBuf>,
}
