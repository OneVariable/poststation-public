use crossterm::event::KeyCode;
use ratatui::{layout::Rect, Frame};

pub mod device;
pub mod device_list;
pub mod normal_window;

#[derive(Debug, PartialEq)]
pub struct JustQuit;

#[derive(Debug, PartialEq)]
pub enum Outcome<T> {
    Continue,
    Terminate(T),
}

pub trait Window {
    type Terminate;
    fn on_key(&mut self, key: KeyCode) -> Outcome<Self::Terminate>;
    fn on_tick(&mut self) -> Outcome<Self::Terminate>;
    fn render(&mut self, frame: &mut Frame<'_>, area: Rect);
}
