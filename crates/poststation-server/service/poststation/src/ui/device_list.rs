use ratatui::{
    layout::{Constraint, Layout, Rect},
    style::{Modifier, Style},
    widgets::{Block, List},
    Frame,
};

use crate::ConnectionState;

use super::normal_window::NormalWindow;

pub fn render(app: &mut NormalWindow, f: &mut Frame, device_area: Rect, menu_area: Rect) {
    // what if the list was emptied?
    // if devices.state.selected().is_none() {
    //     todo!()
    //     // if let Some((pos, dev)) = devices
    //     //     .devices
    //     //     .iter()
    //     //     .enumerate()
    //     //     .find(|(_i, d)| d.name.is_some())
    //     // {
    //     //     devices.selection = dev.name.as_deref().map(str::to_string);
    //     //     devices.state.select(Some(pos));
    //     // }
    // }
    // TODO: robustness fixups if we remove items or whatever

    let chunks = Layout::vertical([Constraint::Min(0), Constraint::Length(2)]).split(device_area);
    let mut dslice = Vec::with_capacity(app.device_list.len() + 1);
    if !app.device_list.is_empty() {
        let pos = app
            .device_list
            .iter()
            .position(|(_k, v)| v.connected == ConnectionState::Disconnected);
        if let Some(p) = pos {
            let (c, d) = app.device_list.split_at(p);
            dslice.extend(c.iter().map(|(_k, v)| v.name.as_str()));
            dslice.push("---");
            dslice.extend(d.iter().map(|(_k, v)| v.name.as_str()));
        } else {
            dslice.extend(app.device_list.iter().map(|(_k, v)| v.name.as_str()));
            dslice.push("---");
        }
    } else {
        dslice.push("---");
    }

    let list = List::new(dslice)
        .block(Block::bordered().title(" [ DEVICES ] "))
        .highlight_style(Style::new().add_modifier(Modifier::REVERSED))
        .highlight_symbol("> ")
        .repeat_highlight_symbol(true);

    f.render_stateful_widget(list, chunks[0], &mut app.state);

    let mut info = vec![];
    let mut active = 0;
    let mut inactive = 0;
    for d in app.device_list.iter() {
        match d.1.connected {
            crate::ConnectionState::Disconnected => inactive += 1,
            crate::ConnectionState::Connected => active += 1,
        }
    }

    info.push(format!("    ACTIVE: {active}"));
    info.push(format!("  INACTIVE: {inactive}"));

    let list = List::new(info);
    f.render_widget(list, chunks[1]);

    if let Some(ser) = app.selected {
        app.render_device(ser, f, menu_area);
    } else {
        app.render_traces(f, menu_area);
    }

    // if let Some(d) = devices.selected_mut() {
    //     // d.render(f, menu_area);
    //     todo!()
    // }
}
