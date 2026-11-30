use std::sync::Arc;

use crossterm::event::KeyCode;
use ratatui::{
    layout::{Constraint, Layout, Rect},
    text::Line,
    Frame,
};

use crate::{
    state::Devices,
    ui::{normal_window::NormalWindow, JustQuit, Outcome, Window},
};

pub struct MainWindow {
    pub(crate) ticks: u32,
    window: NormalWindow,
}

impl MainWindow {
    pub fn new(devices: Arc<Devices>) -> Self {
        Self {
            window: NormalWindow::new(devices),
            ticks: 0,
        }
    }
}

impl Window for MainWindow {
    type Terminate = JustQuit;

    fn on_key(&mut self, key: KeyCode) -> Outcome<JustQuit> {
        self.window.on_key(key)
    }

    fn on_tick(&mut self) -> Outcome<JustQuit> {
        self.ticks = self.ticks.wrapping_add(1);
        self.window.on_tick()
    }

    fn render(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let ch1 = Layout::vertical([Constraint::Length(1), Constraint::Min(0)]).split(area);
        let block = Line::from("[ POSTSTATION ]").centered();
        frame.render_widget(block, ch1[0]);

        self.window.update_list();
        self.window.render(frame, ch1[1])
    }
}
