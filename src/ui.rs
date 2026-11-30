use crate::models::{HttpTransaction, InterceptDecision, ProxyEvent};
use crate::repeater::send_request;
use crate::storage::Storage;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use crossterm::ExecutableCommand;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, BorderType, Borders, Cell, Paragraph, Row, Table, TableState, Tabs, Wrap,
};
use ratatui::{Frame, Terminal};
use std::io::stdout;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::oneshot;

#[derive(PartialEq, Eq, Clone, Copy)]
enum EditMode {
    None,
    Url,
    Headers,
    Body,
}

struct App {
    active_tab: usize,
    transactions: Vec<HttpTransaction>,
    table_state: TableState,
    intercept_enabled: Arc<AtomicBool>,
    pending_intercept: Option<(HttpTransaction, oneshot::Sender<InterceptDecision>)>,
    repeater_tx: Option<HttpTransaction>,
    repeater_status: String,
    edit_mode: EditMode,
    edit_buffer: String,
    filtering: bool,
    filter_query: String,
    storage: Storage,
}

impl App {
    fn new(
        intercept_enabled: Arc<AtomicBool>,
        storage: Storage,
        initial_txs: Vec<HttpTransaction>,
    ) -> Self {
        let mut table_state = TableState::default();
        if !initial_txs.is_empty() {
            table_state.select(Some(0));
        }
        Self {
            active_tab: 0,
            transactions: initial_txs,
            table_state,
            intercept_enabled,
            pending_intercept: None,
            repeater_tx: None,
            repeater_status: "Pilih request di tab History & tekan [r] untuk mula.".to_string(),
            edit_mode: EditMode::None,
            edit_buffer: String::new(),
            filtering: false,
            filter_query: String::new(),
            storage,
        }
    }

    fn filtered_indices(&self) -> Vec<usize> {
        let q = self.filter_query.trim().to_lowercase();
        if q.is_empty() {
            return (0..self.transactions.len()).collect();
        }
        self.transactions
            .iter()
            .enumerate()
            .filter(|(_, tx)| {
                let status_str = tx.status.map(|s| s.to_string()).unwrap_or_default();
                tx.url.to_lowercase().contains(&q)
                    || tx.method.to_lowercase().contains(&q)
                    || status_str.contains(&q)
                    || tx
                        .audit_warnings
                        .iter()
                        .any(|w| w.to_lowercase().contains(&q))
            })
            .map(|(idx, _)| idx)
            .collect()
    }

    fn selected_transaction(&self) -> Option<&HttpTransaction> {
        let indices = self.filtered_indices();
        let selected_row = self.table_state.selected()?;
        let real_idx = *indices.get(selected_row)?;
        self.transactions.get(real_idx)
    }
}

fn parse_headers_text(raw: &str) -> Vec<(String, String)> {
    raw.lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                return None;
            }
            trimmed
                .split_once(':')
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                .filter(|(k, _)| !k.is_empty())
        })
        .collect()
}

pub async fn run_tui(
    mut event_rx: UnboundedReceiver<ProxyEvent>,
    event_tx: UnboundedSender<ProxyEvent>,
    intercept_enabled: Arc<AtomicBool>,
    storage: Storage,
    initial_txs: Vec<HttpTransaction>,
) -> anyhow::Result<()> {
    enable_raw_mode()?;
    stdout().execute(EnterAlternateScreen)?;
    let backend = ratatui::backend::CrosstermBackend::new(stdout());
    let mut terminal = Terminal::new(backend)?;

    let mut app = App::new(intercept_enabled, storage, initial_txs);

    let res = loop {
        while let Ok(ev) = event_rx.try_recv() {
            match ev {
                ProxyEvent::NewTransaction(tx) => {
                    let _ = app.storage.save(&tx);
                    app.transactions.push(tx);
                    if app.table_state.selected().is_none() && !app.filtered_indices().is_empty() {
                        app.table_state.select(Some(0));
                    }
                }
                ProxyEvent::InterceptRequest { tx_data, responder } => {
                    app.pending_intercept = Some((tx_data, responder));
                    app.active_tab = 1;
                }
                ProxyEvent::RepeaterResult(Ok(tx)) => {
                    app.repeater_status = format!("Berjaya! Status: {}", tx.status.unwrap_or(0));
                    app.repeater_tx = Some(tx);
                }
                ProxyEvent::RepeaterResult(Err(err)) => {
                    app.repeater_status = format!("Ralat: {}", err);
                }
            }
        }

        terminal.draw(|f| draw_ui(f, &mut app))?;

        if event::poll(Duration::from_millis(50))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }

                // Mod edit dalam Repeater (URL / Headers / Body)
                if app.edit_mode != EditMode::None {
                    let is_ctrl = key.modifiers.contains(KeyModifiers::CONTROL);

                    match app.edit_mode {
                        EditMode::Url => match key.code {
                            KeyCode::Enter => {
                                if let Some(ref mut tx) = app.repeater_tx {
                                    tx.url = app.edit_buffer.trim().to_string();
                                    app.repeater_status = "URL dikemas kini.".to_string();
                                }
                                app.edit_mode = EditMode::None;
                            }
                            KeyCode::Esc => app.edit_mode = EditMode::None,
                            KeyCode::Backspace => {
                                app.edit_buffer.pop();
                            }
                            KeyCode::Char(c) if !is_ctrl => app.edit_buffer.push(c),
                            _ => {}
                        },
                        EditMode::Headers | EditMode::Body => {
                            if is_ctrl && key.code == KeyCode::Char('s') {
                                if let Some(ref mut tx) = app.repeater_tx {
                                    if app.edit_mode == EditMode::Headers {
                                        tx.req_headers = parse_headers_text(&app.edit_buffer);
                                        app.repeater_status = format!(
                                            "Headers disimpan ({} baris).",
                                            tx.req_headers.len()
                                        );
                                    } else {
                                        tx.req_body = app.edit_buffer.clone();
                                        app.repeater_status = format!(
                                            "Body disimpan ({} bait).",
                                            tx.req_body.len()
                                        );
                                    }
                                }
                                app.edit_mode = EditMode::None;
                            } else {
                                match key.code {
                                    KeyCode::Esc => app.edit_mode = EditMode::None,
                                    KeyCode::Enter => app.edit_buffer.push('\n'),
                                    KeyCode::Tab => app.edit_buffer.push_str("  "),
                                    KeyCode::Backspace => {
                                        app.edit_buffer.pop();
                                    }
                                    KeyCode::Char(c) if !is_ctrl => app.edit_buffer.push(c),
                                    _ => {}
                                }
                            }
                        }
                        EditMode::None => {}
                    }
                    continue;
                }

                // Mod tapisan/carian di tab History
                if app.filtering {
                    match key.code {
                        KeyCode::Enter => app.filtering = false,
                        KeyCode::Esc => {
                            app.filter_query.clear();
                            app.filtering = false;
                            app.table_state
                                .select(if app.transactions.is_empty() { None } else { Some(0) });
                        }
                        KeyCode::Backspace => {
                            app.filter_query.pop();
                            let count = app.filtered_indices().len();
                            app.table_state
                                .select(if count == 0 { None } else { Some(0) });
                        }
                        KeyCode::Char(c) => {
                            app.filter_query.push(c);
                            let count = app.filtered_indices().len();
                            app.table_state
                                .select(if count == 0 { None } else { Some(0) });
                        }
                        _ => {}
                    }
                    continue;
                }

                match key.code {
                    KeyCode::Char('q') => break Ok(()),
                    KeyCode::Tab => app.active_tab = (app.active_tab + 1) % 4,
                    KeyCode::Char('1') => app.active_tab = 0,
                    KeyCode::Char('2') => app.active_tab = 1,
                    KeyCode::Char('3') => app.active_tab = 2,
                    KeyCode::Char('4') => app.active_tab = 3,
                    KeyCode::Char('i') => {
                        let current = app.intercept_enabled.load(Ordering::SeqCst);
                        app.intercept_enabled.store(!current, Ordering::SeqCst);
                    }
                    KeyCode::Char('/') if app.active_tab == 0 => {
                        app.filtering = true;
                    }
                    KeyCode::Esc if app.active_tab == 0 && !app.filter_query.is_empty() => {
                        app.filter_query.clear();
                        app.table_state
                            .select(if app.transactions.is_empty() { None } else { Some(0) });
                    }
                    KeyCode::Down | KeyCode::Char('j') if app.active_tab == 0 => {
                        let count = app.filtered_indices().len();
                        if count > 0 {
                            let i = app.table_state.selected().unwrap_or(0);
                            let next = (i + 1).min(count - 1);
                            app.table_state.select(Some(next));
                        }
                    }
                    KeyCode::Up | KeyCode::Char('k') if app.active_tab == 0 => {
                        let count = app.filtered_indices().len();
                        if count > 0 {
                            let i = app.table_state.selected().unwrap_or(0);
                            app.table_state.select(Some(i.saturating_sub(1)));
                        }
                    }
                    KeyCode::Char('r') if app.active_tab == 0 => {
                        if let Some(tx) = app.selected_transaction().cloned() {
                            app.repeater_tx = Some(tx);
                            app.repeater_status =
                                "Sedia. [m] Method | [e] URL | [h] Headers | [b] Body | [s] Send"
                                    .to_string();
                            app.active_tab = 2;
                        }
                    }
                    KeyCode::Char('f') if app.active_tab == 1 => {
                        if let Some((tx, responder)) = app.pending_intercept.take() {
                            let _ = responder.send(InterceptDecision::Forward(tx));
                        }
                    }
                    KeyCode::Char('d') if app.active_tab == 1 => {
                        if let Some((_, responder)) = app.pending_intercept.take() {
                            let _ = responder.send(InterceptDecision::Drop);
                        }
                    }
                    // Kawalan Repeater
                    KeyCode::Char('m') if app.active_tab == 2 => {
                        if let Some(ref mut tx) = app.repeater_tx {
                            tx.method = match tx.method.as_str() {
                                "GET" => "POST",
                                "POST" => "PUT",
                                "PUT" => "PATCH",
                                "PATCH" => "DELETE",
                                _ => "GET",
                            }
                            .to_string();
                            app.repeater_status = format!("Method ditukar kepada {}.", tx.method);
                        }
                    }
                    KeyCode::Char('e') if app.active_tab == 2 => {
                        if let Some(ref tx) = app.repeater_tx {
                            app.edit_buffer = tx.url.clone();
                            app.edit_mode = EditMode::Url;
                        }
                    }
                    KeyCode::Char('h') if app.active_tab == 2 => {
                        if let Some(ref tx) = app.repeater_tx {
                            app.edit_buffer = tx
                                .req_headers
                                .iter()
                                .map(|(k, v)| format!("{}: {}", k, v))
                                .collect::<Vec<_>>()
                                .join("\n");
                            app.edit_mode = EditMode::Headers;
                        }
                    }
                    KeyCode::Char('b') if app.active_tab == 2 => {
                        if let Some(ref tx) = app.repeater_tx {
                            app.edit_buffer = tx.req_body.clone();
                            app.edit_mode = EditMode::Body;
                        }
                    }
                    KeyCode::Char('s') if app.active_tab == 2 => {
                        if let Some(tx) = app.repeater_tx.clone() {
                            app.repeater_status = "Menghantar request...".to_string();
                            let tx_sender = event_tx.clone();
                            tokio::spawn(async move {
                                let result = send_request(&tx).await.map_err(|e| e.to_string());
                                let _ = tx_sender.send(ProxyEvent::RepeaterResult(result));
                            });
                        }
                    }
                    _ => {}
                }
            }
        }
    };

    disable_raw_mode()?;
    stdout().execute(LeaveAlternateScreen)?;
    res
}

fn draw_ui(f: &mut Frame, app: &mut App) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(0),
            Constraint::Length(3),
        ])
        .split(f.area());

    draw_header(f, app, chunks[0]);

    match app.active_tab {
        0 => draw_history(f, app, chunks[1]),
        1 => draw_intercept(f, app, chunks[1]),
        2 => draw_repeater(f, app, chunks[1]),
        3 => draw_auditor(f, app, chunks[1]),
        _ => {}
    }

    draw_footer_guide(f, app, chunks[2]);
}

fn draw_header(f: &mut Frame, app: &App, area: Rect) {
    let header_chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Min(40), Constraint::Length(38)])
        .split(area);

    let intercept_count = if app.pending_intercept.is_some() {
        " (1!)"
    } else {
        ""
    };
    let total_warnings: usize = app.transactions.iter().map(|t| t.audit_warnings.len()).sum();

    let titles: Vec<Line> = vec![
        Line::from(" 1: History "),
        Line::from(format!(" 2: Intercept{} ", intercept_count)),
        Line::from(" 3: Repeater "),
        Line::from(format!(" 4: Auditor ({}) ", total_warnings)),
    ];

    let tabs = Tabs::new(titles)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(Style::default().fg(Color::Cyan))
                .title(Span::styled(
                    " 🦀 RUSTPROX (127.0.0.1:8080) ",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                )),
        )
        .select(app.active_tab)
        .highlight_style(
            Style::default()
                .fg(Color::Black)
                .bg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        );
    f.render_widget(tabs, header_chunks[0]);

    let is_on = app.intercept_enabled.load(Ordering::SeqCst);
    let status_line = Line::from(vec![
        Span::raw(" Intercept: "),
        if is_on {
            Span::styled(
                " ON ",
                Style::default()
                    .fg(Color::White)
                    .bg(Color::Red)
                    .add_modifier(Modifier::BOLD),
            )
        } else {
            Span::styled(
                " OFF ",
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            )
        },
        Span::raw(format!("  |  DB: {} ", app.transactions.len())),
    ]);

    let status_box = Paragraph::new(status_line).block(
        Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(if is_on { Color::Red } else { Color::Green }))
            .title(" Status "),
    );
    f.render_widget(status_box, header_chunks[1]);
}

fn draw_footer_guide(f: &mut Frame, app: &App, area: Rect) {
    let badge = |k: &str, desc: &str| -> Vec<Span<'static>> {
        vec![
            Span::styled(
                format!(" {} ", k),
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!(" {}  ", desc), Style::default().fg(Color::White)),
        ]
    };

    let mut spans = Vec::new();
    match app.edit_mode {
        EditMode::Url => {
            spans.extend(badge("Enter", "Simpan URL"));
            spans.extend(badge("Esc", "Batal"));
        }
        EditMode::Headers => {
            spans.extend(badge("Ctrl+S", "Simpan Headers"));
            spans.extend(badge("Enter", "Baris Baru (Key: Value)"));
            spans.extend(badge("Esc", "Batal"));
        }
        EditMode::Body => {
            spans.extend(badge("Ctrl+S", "Simpan Body"));
            spans.extend(badge("Enter", "Baris Baru"));
            spans.extend(badge("Tab", "Inden"));
            spans.extend(badge("Esc", "Batal"));
        }
        EditMode::None => {
            if app.filtering {
                spans.extend(badge("Enter", "Kunci Tapisan"));
                spans.extend(badge("Esc", "Padam & Keluar Tapis"));
            } else {
                spans.extend(badge("Tab/1-4", "Tukar Tab"));
                spans.extend(badge("i", "Intercept"));
                match app.active_tab {
                    0 => {
                        spans.extend(badge("/", "Tapis"));
                        spans.extend(badge("j/k", "Pilih"));
                        spans.extend(badge("r", "Repeater"));
                    }
                    1 => {
                        spans.extend(badge("f", "Forward"));
                        spans.extend(badge("d", "Drop"));
                    }
                    2 => {
                        spans.extend(badge("m", "Method"));
                        spans.extend(badge("e", "URL"));
                        spans.extend(badge("h", "Headers"));
                        spans.extend(badge("b", "Body"));
                        spans.extend(badge("s", "Send"));
                    }
                    _ => {}
                }
                spans.extend(badge("q", "Keluar"));
            }
        }
    }

    let guide = Paragraph::new(Line::from(spans)).block(
        Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(Color::DarkGray))
            .title(Span::styled(
                " Panduan Kekunci ",
                Style::default().fg(Color::Yellow),
            )),
    );
    f.render_widget(guide, area);
}

fn format_headers(headers: &[(String, String)]) -> Vec<Line<'static>> {
    headers
        .iter()
        .map(|(k, v)| {
            Line::from(vec![
                Span::styled(
                    format!("{}: ", k),
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(v.clone(), Style::default().fg(Color::Gray)),
            ])
        })
        .collect()
}

fn draw_history(f: &mut Frame, app: &mut App, area: Rect) {
    let split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Percentage(45),
            Constraint::Min(0),
        ])
        .split(area);

    let indices = app.filtered_indices();

    let filter_line = if app.filtering {
        Line::from(vec![
            Span::styled(" 🔍 Tapis: ", Style::default().fg(Color::Yellow)),
            Span::styled(
                format!("{}█", app.filter_query),
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("  ({}/{})", indices.len(), app.transactions.len()),
                Style::default().fg(Color::Gray),
            ),
        ])
    } else if !app.filter_query.is_empty() {
        Line::from(vec![
            Span::styled(" 🔍 Tapisan Aktif: ", Style::default().fg(Color::Green)),
            Span::styled(
                format!("\"{}\"", app.filter_query),
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!(
                    "  ({}/{} padanan — tekan [Esc] untuk padam)",
                    indices.len(),
                    app.transactions.len()
                ),
                Style::default().fg(Color::DarkGray),
            ),
        ])
    } else {
        Line::from(Span::styled(
            " 🔍 Tekan [/] untuk tapis ikut URL, method (GET/POST), kod status (200/404), atau amaran audit...",
            Style::default().fg(Color::DarkGray),
        ))
    };

    let filter_box = Paragraph::new(filter_line).block(
        Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(if app.filtering {
                Color::Yellow
            } else {
                Color::DarkGray
            }))
            .title(" Carian & Tapisan "),
    );
    f.render_widget(filter_box, split[0]);

    let rows: Vec<Row> = indices
        .iter()
        .filter_map(|&idx| app.transactions.get(idx))
        .map(|tx| {
            let method_color = match tx.method.as_str() {
                "GET" => Color::Green,
                "POST" => Color::Yellow,
                "DELETE" => Color::Red,
                _ => Color::Cyan,
            };
            let status_color = match tx.status {
                Some(200..=299) => Color::Green,
                Some(300..=399) => Color::Cyan,
                Some(400..=499) => Color::Yellow,
                Some(500..=599) => Color::Red,
                _ => Color::Gray,
            };
            let (audit_text, audit_color) = if tx.audit_warnings.is_empty() {
                ("✓ Bersih".to_string(), Color::Green)
            } else {
                (format!("⚠ {} amaran", tx.audit_warnings.len()), Color::Yellow)
            };

            Row::new(vec![
                Cell::from(tx.id.to_string()),
                Cell::from(tx.timestamp.clone()).style(Style::default().fg(Color::DarkGray)),
                Cell::from(tx.method.clone()).style(
                    Style::default()
                        .fg(method_color)
                        .add_modifier(Modifier::BOLD),
                ),
                Cell::from(tx.status.map(|s| s.to_string()).unwrap_or("-".to_string()))
                    .style(Style::default().fg(status_color)),
                Cell::from(tx.url.clone()),
                Cell::from(audit_text).style(Style::default().fg(audit_color)),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(5),
            Constraint::Length(10),
            Constraint::Length(8),
            Constraint::Length(8),
            Constraint::Min(25),
            Constraint::Length(14),
        ],
    )
    .header(
        Row::new(vec!["ID", "Masa", "Method", "Status", "URL", "Audit"]).style(
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .title(format!(" HTTP History ({}) ", indices.len())),
    )
    .highlight_symbol("► ")
    .row_highlight_style(
        Style::default()
            .bg(Color::Rgb(45, 55, 72))
            .add_modifier(Modifier::BOLD),
    );

    f.render_stateful_widget(table, split[1], &mut app.table_state);

    let detail_panes = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(split[2]);

    if let Some(tx) = app.selected_transaction() {
        let mut req_lines = vec![
            Line::from(vec![
                Span::styled(
                    format!("{} ", tx.method),
                    Style::default()
                        .fg(Color::Green)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(tx.url.clone(), Style::default().fg(Color::White)),
            ]),
            Line::from(""),
        ];
        req_lines.extend(format_headers(&tx.req_headers));
        if !tx.req_body.is_empty() {
            req_lines.push(Line::from(""));
            req_lines.push(Line::from(Span::styled(
                tx.req_body.chars().take(1000).collect::<String>(),
                Style::default().fg(Color::White),
            )));
        }

        let req_widget = Paragraph::new(req_lines)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_type(BorderType::Rounded)
                    .title(" Request "),
            )
            .wrap(Wrap { trim: false });
        f.render_widget(req_widget, detail_panes[0]);

        let mut res_lines = vec![
            Line::from(vec![
                Span::styled("Status: ", Style::default().fg(Color::Cyan)),
                Span::styled(
                    tx.status.map(|s| s.to_string()).unwrap_or("-".to_string()),
                    Style::default()
                        .fg(Color::Green)
                        .add_modifier(Modifier::BOLD),
                ),
            ]),
            Line::from(""),
        ];
        res_lines.extend(format_headers(&tx.res_headers));
        res_lines.push(Line::from(""));
        res_lines.push(Line::from(Span::styled(
            tx.res_body.chars().take(1200).collect::<String>(),
            Style::default().fg(Color::White),
        )));

        let res_widget = Paragraph::new(res_lines)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_type(BorderType::Rounded)
                    .title(" Response "),
            )
            .wrap(Wrap { trim: false });
        f.render_widget(res_widget, detail_panes[1]);
    } else {
        let msg = if app.transactions.is_empty() {
            "\n  Belum ada trafik direkodkan.\n  Uji: curl --cacert certs/ca.crt -x http://127.0.0.1:8080 https://httpbin.org/get"
        } else {
            "\n  Tiada transaksi yang sepadan dengan tapisan carian anda."
        };
        let empty = Paragraph::new(msg)
            .style(Style::default().fg(Color::DarkGray))
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_type(BorderType::Rounded)
                    .title(" Butiran Request / Response "),
            );
        f.render_widget(empty, split[2]);
    }
}

fn draw_intercept(f: &mut Frame, app: &App, area: Rect) {
    let mut lines = Vec::new();
    let border_color = if let Some((ref tx, _)) = app.pending_intercept {
        lines.push(Line::from(Span::styled(
            " ⏸ REQUEST DITAHAN — Menunggu keputusan anda!",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        )));
        lines.push(Line::from(""));
        lines.push(Line::from(vec![
            Span::styled(
                format!("{} ", tx.method),
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw(tx.url.clone()),
        ]));
        lines.push(Line::from(""));
        lines.extend(format_headers(&tx.req_headers));
        if !tx.req_body.is_empty() {
            lines.push(Line::from(""));
            lines.push(Line::from(tx.req_body.clone()));
        }
        Color::Red
    } else {
        lines.push(Line::from(""));
        lines.push(Line::from(Span::styled(
            "  Tiada request yang ditahan buat masa ini.",
            Style::default().fg(Color::DarkGray),
        )));
        lines.push(Line::from(
            "  Tekan [i] untuk hidupkan mod Intercept, kemudian hantar trafik.",
        ));
        Color::DarkGray
    };

    let p = Paragraph::new(lines)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .border_style(Style::default().fg(border_color))
                .title(" Intercept Queue "),
        )
        .wrap(Wrap { trim: false });
    f.render_widget(p, area);
}

fn draw_repeater(f: &mut Frame, app: &App, area: Rect) {
    let Some(ref tx) = app.repeater_tx else {
        let empty = Paragraph::new(format!("\n  {}", app.repeater_status))
            .style(Style::default().fg(Color::DarkGray))
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_type(BorderType::Rounded)
                    .title(" Request Repeater "),
            );
        f.render_widget(empty, area);
        return;
    };

    let panes = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(area);

    // Pecahkan panel kiri kepada: Info (Method/URL), Headers, dan Body
    let req_sections = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(5),
            Constraint::Percentage(45),
            Constraint::Min(5),
        ])
        .split(panes[0]);

    // 1. Kotak Info (Status, Method, URL)
    let url_line = if app.edit_mode == EditMode::Url {
        Line::from(vec![
            Span::styled("URL [e]: ", Style::default().fg(Color::Yellow)),
            Span::styled(
                format!("{}█", app.edit_buffer),
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
        ])
    } else {
        Line::from(vec![
            Span::styled("URL [e]: ", Style::default().fg(Color::Cyan)),
            Span::raw(tx.url.clone()),
        ])
    };

    let info_lines = vec![
        Line::from(Span::styled(
            app.repeater_status.clone(),
            Style::default().fg(Color::Yellow),
        )),
        Line::from(vec![
            Span::styled("Method [m]: ", Style::default().fg(Color::Cyan)),
            Span::styled(
                tx.method.clone(),
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
        url_line,
    ];

    let info_box = Paragraph::new(info_lines).block(
        Block::default()
            .borders(Borders::ALL)
            .border_type(BorderType::Rounded)
            .border_style(Style::default().fg(if app.edit_mode == EditMode::Url {
                Color::Yellow
            } else {
                Color::White
            }))
            .title(" Request Info "),
    );
    f.render_widget(info_box, req_sections[0]);

    // 2. Kotak Headers [h]
    let (headers_widget, headers_border, headers_title) = if app.edit_mode == EditMode::Headers {
        (
            Paragraph::new(format!("{}█", app.edit_buffer))
                .style(Style::default().fg(Color::Yellow)),
            Color::Yellow,
            " Headers [EDITING — Ctrl+S simpan] ",
        )
    } else {
        let lines = if tx.req_headers.is_empty() {
            vec![Line::from(Span::styled(
                "(Tiada headers — tekan [h] untuk tambah)",
                Style::default().fg(Color::DarkGray),
            ))]
        } else {
            format_headers(&tx.req_headers)
        };
        (Paragraph::new(lines), Color::White, " Headers [h] ")
    };

    f.render_widget(
        headers_widget
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_type(BorderType::Rounded)
                    .border_style(Style::default().fg(headers_border))
                    .title(headers_title),
            )
            .wrap(Wrap { trim: false }),
        req_sections[1],
    );

    // 3. Kotak Body [b]
    let (body_widget, body_border, body_title) = if app.edit_mode == EditMode::Body {
        (
            Paragraph::new(format!("{}█", app.edit_buffer))
                .style(Style::default().fg(Color::Yellow)),
            Color::Yellow,
            " Body [EDITING — Ctrl+S simpan] ",
        )
    } else {
        let content = if tx.req_body.is_empty() {
            Line::from(Span::styled(
                "(Kosong — tekan [b] untuk masukkan JSON/body)",
                Style::default().fg(Color::DarkGray),
            ))
        } else {
            Line::from(Span::styled(
                tx.req_body.clone(),
                Style::default().fg(Color::White),
            ))
        };
        (
            Paragraph::new(vec![content]),
            Color::White,
            " Body [b] ",
        )
    };

    f.render_widget(
        body_widget
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_type(BorderType::Rounded)
                    .border_style(Style::default().fg(body_border))
                    .title(body_title),
            )
            .wrap(Wrap { trim: false }),
        req_sections[2],
    );

    // Panel Kanan: Response Headers + Body
    let mut res_lines = vec![
        Line::from(vec![
            Span::styled("Status: ", Style::default().fg(Color::Cyan)),
            Span::styled(
                tx.status.map(|s| s.to_string()).unwrap_or("-".to_string()),
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
        Line::from(""),
    ];
    res_lines.extend(format_headers(&tx.res_headers));
    res_lines.push(Line::from(""));
    res_lines.push(Line::from(Span::styled(
        tx.res_body.chars().take(2000).collect::<String>(),
        Style::default().fg(Color::White),
    )));

    let res_p = Paragraph::new(res_lines)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .title(format!(" Response ({:?}) ", tx.status)),
        )
        .wrap(Wrap { trim: false });
    f.render_widget(res_p, panes[1]);
}

fn draw_auditor(f: &mut Frame, app: &App, area: Rect) {
    let mut lines = Vec::new();
    for tx in &app.transactions {
        if !tx.audit_warnings.is_empty() {
            lines.push(Line::from(vec![
                Span::styled(
                    format!("#{} [{}] ", tx.id, tx.method),
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw(tx.url.clone()),
            ]));
            for w in &tx.audit_warnings {
                lines.push(Line::from(Span::styled(
                    format!("   ⚠ {}", w),
                    Style::default().fg(Color::Yellow),
                )));
            }
            lines.push(Line::from(""));
        }
    }

    if lines.is_empty() {
        lines.push(Line::from(Span::styled(
            "\n  Tiada amaran audit pasif direkodkan lagi.",
            Style::default().fg(Color::DarkGray),
        )));
    }

    let p = Paragraph::new(lines)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_type(BorderType::Rounded)
                .title(" Passive Security Auditor "),
        )
        .wrap(Wrap { trim: false });
    f.render_widget(p, area);
}
