use postcard_schema::Schema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Schema)]
pub enum MenuState {
    Info,
    Logs,
    Endpoints,
    Topics,
    History,
    Tracing,
}

impl Default for MenuState {
    fn default() -> Self {
        Self::Info
    }
}
