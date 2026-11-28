use std::{collections::VecDeque, fmt::Write, sync::Arc};

use crossterm::event::KeyCode;
use postcard_rpc::host_client::{EndpointReport, SchemaReport, TopicReport};
use postcard_schema::schema::owned::OwnedNamedType;
use ratatui::{
    layout::{Constraint, Layout, Rect},
    style::{Modifier, Style},
    text::Line,
    widgets::{Block, List, ListState, Tabs},
    Frame,
};

use crate::{
    id_to_time,
    state::{
        fmt_event,
        state_types::{DeviceState, EndpointKey, Serial64, TopicKey},
        Devices,
    },
    ConnectionState,
};

use super::{device::MenuState, JustQuit, Outcome, Window};

// TODO: This should be broken up into multiple `Window` impls, this will make
// it easier to handle the UI navigation where we want to have selected windows

pub struct NormalWindow {
    devices: Arc<Devices>,
    pub(crate) device_list: Vec<(Serial64, DeviceState)>,
    pub(crate) state: ListState,
    pub(crate) menu_state: MenuState,
    pub(crate) selected: Option<Serial64>,
}

impl NormalWindow {
    pub fn new(devices: Arc<Devices>) -> Self {
        Self {
            devices,
            device_list: vec![],
            state: ListState::default(),
            menu_state: MenuState::default(),
            selected: None,
        }
    }
}

impl Window for NormalWindow {
    type Terminate = JustQuit;

    fn on_key(&mut self, key: KeyCode) -> Outcome<JustQuit> {
        match key {
            KeyCode::Char('q') | KeyCode::Esc => {
                return Outcome::Terminate(JustQuit);
            }
            KeyCode::Up => {
                self.move_up();
            }
            KeyCode::Down => {
                self.move_down();
            }
            KeyCode::Left => {
                self.move_left();
            }
            KeyCode::Right => {
                self.move_right();
            }
            _ => {}
        }
        Outcome::Continue
    }

    fn on_tick(&mut self) -> Outcome<JustQuit> {
        Outcome::Continue
    }

    fn render(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let chunks = Layout::horizontal([Constraint::Length(16), Constraint::Min(0)]).split(area);
        let block = Block::bordered();
        let inner = block.inner(chunks[1]);
        frame.render_widget(block, chunks[1]);

        super::device_list::render(self, frame, chunks[0], inner);
    }
}

impl NormalWindow {
    pub fn update_list(&mut self) {
        self.device_list = self.devices.all_devices();

        if self.device_list.is_empty() {
            self.selected = None;
            self.state.select(None);
            return;
        }

        self.device_list
            .sort_unstable_by(|a, b| match b.1.connected.cmp(&a.1.connected) {
                std::cmp::Ordering::Equal => a.1.name.trim().cmp(b.1.name.trim()),
                other => other,
            });

        if let Some(ser) = self.selected {
            if !self.device_list.iter().any(|(k, _v)| &ser == k) {
                self.selected = None;
            }
        }

        if self.selected.is_none() {
            if let Some(d) = self.device_list.first() {
                self.selected = Some(d.0);
            }
        }

        if let Some(ser) = self.selected {
            let pos = self.device_list.iter().enumerate().find_map(|(i, (k, v))| {
                if &ser == k {
                    if v.connected == ConnectionState::Disconnected {
                        // compensate for splitting bar
                        Some(i + 1)
                    } else {
                        Some(i)
                    }
                } else {
                    None
                }
            });
            self.state.select(pos);
        } else {
            self.state.select(None);
        }
    }

    pub fn move_down(&mut self) {
        let Some(sel) = self.selected else {
            return;
        };

        let Some(pos) = self.device_list.iter().position(|(k, _v)| *k == sel) else {
            return;
        };

        let now = self.device_list.get(pos).unwrap();
        let Some(nxtpos) = pos.checked_add(1) else {
            return;
        };
        let Some(nxt) = self.device_list.get(nxtpos) else {
            return;
        };

        if now.1.connected == ConnectionState::Connected
            && nxt.1.connected == ConnectionState::Disconnected
        {
            self.selected = Some(nxt.0);
            // self.state.select(Some(pos + 2));
        } else {
            self.selected = Some(nxt.0);
            // self.state.select(Some(pos + 1));
        }
    }

    pub fn move_up(&mut self) {
        let Some(sel) = self.selected else {
            return;
        };

        let Some(pos) = self.device_list.iter().position(|(k, _v)| *k == sel) else {
            return;
        };

        let now = self.device_list.get(pos).unwrap();
        let Some(nxtpos) = pos.checked_sub(1) else {
            return;
        };
        let Some(nxt) = self.device_list.get(nxtpos) else {
            return;
        };

        if now.1.connected == ConnectionState::Connected
            && nxt.1.connected == ConnectionState::Disconnected
        {
            self.selected = Some(nxt.0);
            // self.state.select(Some(pos - 2));
        } else {
            self.selected = Some(nxt.0);
            // self.state.select(Some(pos - 1));
        }
    }

    pub fn render_device(&mut self, serial: Serial64, frame: &mut Frame, area: Rect) {
        let chunks = Layout::vertical([
            Constraint::Min(0),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .split(area);

        let tabs = [
            "[ INFO ]",
            "[ LOGS ]",
            "[ ENDPOINTS ]",
            "[ TOPICS ]",
            "[ HISTORY ]",
            "[ TRACING ]",
        ];

        let idx = match self.menu_state {
            MenuState::Info => {
                self.render_info(serial, frame, chunks[0]);
                0
            }
            MenuState::Logs => {
                self.render_logs(serial, frame, chunks[0]);
                1
            }
            MenuState::Endpoints => {
                self.render_endpoints(serial, frame, chunks[0]);
                2
            }
            MenuState::Topics => {
                self.render_topics(serial, frame, chunks[0]);
                3
            }
            MenuState::History => {
                self.render_history(serial, frame, chunks[0]);
                4
            }
            MenuState::Tracing => {
                self.render_traces(frame, chunks[0]);
                5
            }
        };

        let div = "-".repeat(chunks[1].width.into());
        let div = Line::from(div);
        frame.render_widget(div, chunks[1]);

        let tabs = tabs
            .iter()
            .map(|t| Line::from(*t))
            .collect::<Tabs>()
            .highlight_style(Style::default().add_modifier(Modifier::REVERSED))
            .select(idx)
            .divider("");

        frame.render_widget(tabs, chunks[2]);
    }

    pub fn move_left(&mut self) {
        self.menu_state = match self.menu_state {
            MenuState::Info => MenuState::Info,
            MenuState::Logs => MenuState::Info,
            MenuState::Endpoints => MenuState::Logs,
            MenuState::Topics => MenuState::Endpoints,
            MenuState::History => MenuState::Topics,
            MenuState::Tracing => MenuState::History,
        };
    }

    pub fn move_right(&mut self) {
        self.menu_state = match self.menu_state {
            MenuState::Info => MenuState::Logs,
            MenuState::Logs => MenuState::Endpoints,
            MenuState::Endpoints => MenuState::Topics,
            MenuState::Topics => MenuState::History,
            MenuState::History => MenuState::Tracing,
            MenuState::Tracing => MenuState::Tracing,
        };
    }

    pub fn render_logs(&mut self, serial: Serial64, frame: &mut Frame, area: Rect) {
        let logs = self
            .devices
            .most_recent_logs(serial, area.height.into())
            .into_iter()
            .rev()
            .map(|(k, v)| {
                let time = id_to_time(k.id).time();
                format!("{}: {}", time, v)
            })
            .collect::<Vec<_>>();
        let logs = List::new(logs);
        frame.render_widget(logs, area);
    }

    pub fn render_info(&mut self, serial: Serial64, frame: &mut Frame, area: Rect) {
        let Some(state) = self.devices.get_device(serial) else {
            return;
        };

        let lines = format!(
            "
- NAME:       {}
- STATE:      {:?}
- SERIAL:     {:016X}
- USB INFO:
    - SERIAL: {}
    - MFGR:   {}
    - PROD:   {}
",
            state.name.trim(),
            state.connected,
            state.serial,
            state.info.usb_serial_number.as_deref().unwrap_or("???"),
            state.info.usb_manufacturer.as_deref().unwrap_or("???"),
            state.info.usb_product.as_deref().unwrap_or("???"),
        );
        let lines = lines.trim().lines().map(Line::from).collect::<Vec<_>>();
        let lines = List::new(lines);
        frame.render_widget(lines, area);
    }

    pub fn render_traces(&mut self, frame: &mut Frame, area: Rect) {
        let mut last_date = None;
        let events = self
            .devices
            .most_recent_traces(area.height.into())
            .into_iter()
            .rev();

        let mut lines = vec![];
        for (k, v) in events {
            let dt = id_to_time(k);
            if Some(dt.date_naive()) != last_date {
                lines.push(format!("=== {} ===", dt.date_naive()));
                last_date = Some(dt.date_naive());
            }
            let time = dt.time();
            let evt = fmt_event(&v);
            lines.push(format!("{} [{:?}]: {}", time, v.metadata.level, evt));
        }

        let lines = List::new(lines);
        frame.render_widget(lines, area);
    }

    pub fn render_topics(&mut self, serial: Serial64, frame: &mut Frame, area: Rect) {
        let Some(state) = self.devices.get_device(serial) else {
            return;
        };

        let mut lines = String::new();
        let dflt = SchemaReport::default();
        let mut unique = state
            .schema
            .types
            .difference(&dflt.types)
            .collect::<Vec<_>>();
        unique.sort_unstable_by_key(|t| t.name.as_str());
        lines += "# Types:\n\n";
        for ty in unique {
            // TODO: We probably want to filter out "standard" path types
            let tystring = ty.to_pseudocode();
            let data = bullet_wrap(&tystring, usize::from(area.width.saturating_sub(2)));
            lines += &data;
        }
        lines += "\n";
        lines += "# Topics (by path):\n\n";

        fn topic_path(r: &TopicReport) -> String {
            format!("'{}'", r.path)
        }

        fn topic_ty_name(r: &TopicReport) -> String {
            r.ty.name.clone()
        }

        // TODO: what to do with topics_in?
        let table = tableator(
            &state.schema.topics_out,
            &[("Path", topic_path), ("Type Name", topic_ty_name)],
        );
        lines += &table;
        // let lines = format!("TOPICS: {:#?}", self.schemas.topics);
        let lines = lines.trim().lines().map(Line::from).collect::<Vec<_>>();
        let lines = List::new(lines);
        frame.render_widget(lines, area);
    }

    pub fn render_endpoints(&mut self, serial: Serial64, frame: &mut Frame, area: Rect) {
        let Some(state) = self.devices.get_device(serial) else {
            return;
        };

        // let lines = format!("ENDPOINTS: {:#?}", state.schema.endpoints);

        let mut lines = String::new();
        let dflt = SchemaReport::default();
        let mut unique = state
            .schema
            .types
            .difference(&dflt.types)
            .collect::<Vec<_>>();
        unique.sort_unstable_by_key(|t| t.name.as_str());
        lines += "# Types:\n\n";
        for ty in unique {
            // TODO: We probably want to filter out "standard" path types
            let tystring = ty.to_pseudocode();
            let data = bullet_wrap(&tystring, usize::from(area.width.saturating_sub(2)));
            lines += &data;
        }
        lines += "\n";
        lines += "# Endpoints (by path):\n\n";

        fn endpoint_path(r: &EndpointReport) -> String {
            format!("'{}'", r.path)
        }

        fn req_ty_name(r: &EndpointReport) -> String {
            r.req_ty.name.clone()
        }

        fn resp_ty_name(r: &EndpointReport) -> String {
            r.resp_ty.name.clone()
        }

        // TODO: what to do with topics_in?
        let table = tableator(
            &state.schema.endpoints,
            &[
                ("Path", endpoint_path),
                ("Request Type", req_ty_name),
                ("Response Type", resp_ty_name),
            ],
        );
        lines += &table;

        let lines = lines.trim().lines().map(Line::from).collect::<Vec<_>>();
        let lines = List::new(lines);
        frame.render_widget(lines, area);
    }

    pub fn render_history(&mut self, serial: Serial64, frame: &mut Frame, area: Rect) {
        let Some(device) = self.devices.get_device(serial) else {
            return;
        };

        enum TorE<'a> {
            TopicOut((TopicKey, Vec<u8>, &'a OwnedNamedType)),
            TopicIn((TopicKey, Vec<u8>, &'a OwnedNamedType)),
            Endpoint((EndpointKey, Vec<u8>, &'a EndpointReport)),
        }

        let count = area.height.into();

        let mut tore = vec![];

        for tos in device.schema.topics_out.iter() {
            tore.extend(
                self.devices
                    .most_recent_topics_out_by_path_key(serial, &tos.path, tos.key, count)
                    .into_iter()
                    .rev()
                    .map(|(tk, dat)| TorE::TopicOut((tk, dat, &tos.ty))),
            );
        }

        for tis in device.schema.topics_in.iter() {
            tore.extend(
                self.devices
                    .most_recent_topics_in_by_path_key(serial, &tis.path, tis.key, count)
                    .into_iter()
                    .rev()
                    .map(|(tk, dat)| TorE::TopicIn((tk, dat, &tis.ty))),
            );
        }

        for ep in device.schema.endpoints.iter() {
            tore.extend(
                self.devices
                    .most_recent_endpoints(serial, &ep.path, count)
                    .into_iter()
                    .rev()
                    .map(|(ek, dat)| TorE::Endpoint((ek, dat, ep))),
            );
        }

        // Now we need to sort by time
        tore.sort_by_key(|item| match item {
            TorE::TopicOut((k, _v, _ont)) => id_to_time(k.id),
            TorE::TopicIn((k, _v, _ont)) => id_to_time(k.id),
            TorE::Endpoint((k, _v, _epr)) => id_to_time(k.msg_id),
        });

        let list = tore
            .into_iter()
            .map(|item| match item {
                TorE::TopicOut((k, v, ont)) => {
                    let time = id_to_time(k.id).time();

                    let Ok(msg) = postcard_dyn::from_slice_dyn(ont, v.as_slice()) else {
                        // TODO: logs?
                        return String::from("Uh Oh");
                    };
                    format!("{}: <-T '{}' {}", time, k.path, msg)
                }
                TorE::TopicIn((k, v, ont)) => {
                    let time = id_to_time(k.id).time();

                    let Ok(msg) = postcard_dyn::from_slice_dyn(ont, v.as_slice()) else {
                        // TODO: logs?
                        return String::from("Uh Oh");
                    };
                    format!("{}: T-> '{}' {}", time, k.path, msg)
                }
                TorE::Endpoint((k, v, epr)) => {
                    let time = id_to_time(k.msg_id).time();

                    let (symbol, ty) = if (epr.req_key == epr.resp_key) && epr.req_key == k.key {
                        ("<E>", &epr.req_ty)
                    } else if k.key == epr.req_key {
                        ("E->", &epr.req_ty)
                    } else if k.key == epr.resp_key {
                        ("<-E", &epr.resp_ty)
                    } else {
                        return String::from("Unexpected Key?");
                    };

                    let Ok(msg) = postcard_dyn::from_slice_dyn(ty, v.as_slice()) else {
                        // TODO: logs?
                        return String::from("Uh Oh");
                    };
                    format!("{}: {symbol} '{}' ({:08X}) {}", time, k.path, k.seq_no, msg)
                }
            })
            .rev()
            .take(area.height.into())
            .rev()
            .collect::<Vec<_>>();

        let list = List::new(list);
        frame.render_widget(list, area);
    }
}

type Columnators<'a, 'b, T> = &'a [(&'b str, fn(&T) -> String)];

fn tableator<T>(data: &[T], columnar: Columnators<'_, '_, T>) -> String {
    let mut columns = vec![];
    for (title, f) in columnar {
        let mut max = title.len();
        let fields = data
            .iter()
            .map(|i| {
                let s = f(i);
                max = max.max(s.len());
                s
            })
            .collect::<VecDeque<String>>();
        columns.push((*title, max, fields));
    }

    let mut out = String::new();

    out += "|";
    for (t, len, _elemvd) in columns.iter() {
        let _ = write!(&mut out, " {t:0$} |", len);
    }
    out += "\n|";
    for (_t, len, _elemvd) in columns.iter() {
        let _ = write!(&mut out, " {:-^1$} |", "", len);
    }
    out += "\n";

    'outer: loop {
        let mut first = true;

        for (_t, len, elemvd) in columns.iter_mut() {
            let Some(elem) = elemvd.pop_front() else {
                break 'outer;
            };
            if first {
                out += "|";
                first = false;
            }
            let _ = write!(&mut out, " {elem:0$} |", len);
        }
        out += "\n";
    }

    out
}

fn bullet_wrap(s: &str, width: usize) -> String {
    let mut window = s.split_whitespace().collect::<VecDeque<_>>();
    let mut first = true;
    let mut lines = String::new();
    'win: loop {
        if first {
            lines += "- ";
            first = false;
        } else {
            lines += "  ";
        }

        let mut len_remain = width;
        let mut any_processed = false;
        while let Some(w) = window.pop_front() {
            if w.len() + 1 < len_remain {
                lines += w;
                lines += " ";
                len_remain -= 1;
                len_remain -= w.len();
                any_processed = true;
            } else if any_processed {
                window.push_front(w);
                lines += "\n";
                continue 'win;
            } else {
                // tiny window
                lines += "...\n";
                break 'win;
            }
        }
        lines += "\n";
        break;
    }
    lines
}

#[cfg(test)]
mod test {
    use super::tableator;

    struct Example<'a> {
        foo: &'a str,
        bar: &'a str,
        baz: &'a str,
    }

    impl Example<'_> {
        fn get_foo(&self) -> String {
            self.foo.to_string()
        }
        fn get_bar(&self) -> String {
            self.bar.to_string()
        }
        fn get_baz(&self) -> String {
            self.baz.to_string()
        }
    }

    const EXPECTED: &str = "
| foo | barbar        | bazbazbaz            |
| --- | ------------- | -------------------- |
| hi  | ho            | he                   |
| hi  | ho            | he                   |
| hi  | hohohohohooho | he                   |
| hi  | ho            | hehehehehehehehehehe |
";

    #[test]
    fn table() {
        let arr = &[
            Example {
                foo: "hi",
                bar: "ho",
                baz: "he",
            },
            Example {
                foo: "hi",
                bar: "ho",
                baz: "he",
            },
            Example {
                foo: "hi",
                bar: "hohohohohooho",
                baz: "he",
            },
            Example {
                foo: "hi",
                bar: "ho",
                baz: "hehehehehehehehehehe",
            },
        ];

        let out = tableator(
            arr,
            &[
                ("foo", Example::get_foo),
                ("barbar", Example::get_bar),
                ("bazbazbaz", Example::get_baz),
            ],
        );
        assert_eq!(out.as_str().trim(), EXPECTED.trim());
    }
}
