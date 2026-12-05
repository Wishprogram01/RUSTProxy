<div align="center">

# rustprox

**Local HTTP/HTTPS Intercepting Proxy, Request Repeater & Passive Security Auditor in Terminal**

[![Rust](https://img.shields.io/badge/Rust-2021-000000?style=for-the-badge&logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![Tokio](https://img.shields.io/badge/Tokio-Async_Runtime-24292F?style=for-the-badge&logo=rust&logoColor=white)](https://tokio.rs/)
[![Ratatui](https://img.shields.io/badge/Ratatui-TUI-1F2937?style=for-the-badge&logo=gnubash&logoColor=white)](https://ratatui.rs/)
[![Rustls](https://img.shields.io/badge/TLS-Rustls_%2B_rcgen-0E7490?style=for-the-badge&logo=letsencrypt&logoColor=white)](https://github.com/rustls/rustls)
[![SQLite](https://img.shields.io/badge/Storage-SQLite-003B57?style=for-the-badge&logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![Platform](https://img.shields.io/badge/Linux-Ubuntu-E95420?style=for-the-badge&logo=ubuntu&logoColor=white)](https://ubuntu.com/)

</div>

---

## Overview

`rustprox` is a lightweight, keyboard-driven terminal intercepting proxy built in Rust. Designed for API debugging, traffic inspection, and defensive security auditing of your own applications, it brings core proxy workflows into a fast, zero-bloat TUI powered by `tokio`, `hyper`, `rustls`, `rusqlite`, and `ratatui`.

---

## Preview

<!-- Replace with your actual terminal screenshot in assets/preview.png -->
<!-- ![rustprox TUI Preview](assets/preview.png) -->

```text
╭─ RUSTPROX (127.0.0.1:8080) ──────────────────────────╮╭─ Status ──────────────────────────╮
│  1: History  │ 2: Intercept │ 3: Repeater │ 4: Audit ││ Intercept: OFF  |  DB: 12         │
╰──────────────────────────────────────────────────────╯╰───────────────────────────────────╯
╭─ Carian & Tapisan ────────────────────────────────────────────────────────────────────────╮
│  Tapisan Aktif: "httpbin"  (3/12 padanan — tekan [Esc] untuk padam)                       │
╰───────────────────────────────────────────────────────────────────────────────────────────╯
╭─ HTTP History (3) ────────────────────────────────────────────────────────────────────────╮
│   ID   Masa      Method  Status  URL                              Audit                   │
│ ► 10   17:40:12  GET     200     https://httpbin.org/get          3 amaran                │
│   11   17:41:05  POST    200     https://httpbin.org/post         3 amaran                │
│   12   17:42:19  GET     200     https://httpbin.org/headers      3 amaran                │
╰───────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Request ───────────────────────────────────╮╭─ Response ─────────────────────────────────╮
│ GET https://httpbin.org/get                 ││ Status: 200                                │
│                                             ││                                            │
│ host: httpbin.org                           ││ content-type: application/json             │
│ user-agent: curl/8.5.0                      ││ access-control-allow-origin: *             │
│ accept: */*                                 ││                                            │
│                                             ││ { "url": "https://httpbin.org/get" }       │
╰─────────────────────────────────────────────╯╰────────────────────────────────────────────╯
╭─ Panduan Kekunci ─────────────────────────────────────────────────────────────────────────╮
│ Tab/1-4 Tukar Tab  i Intercept  / Tapis  j/k Pilih  r Repeater  q Keluar                  │
╰───────────────────────────────────────────────────────────────────────────────────────────╯
```

---

## Core Modules

| Module | Capability | Implementation |
| :--- | :--- | :--- |
| **HTTP/HTTPS History** | Captures live HTTP & HTTPS (`CONNECT`) traffic on `127.0.0.1:8080` with split-pane inspection and instant `/` search filtering. | `hyper`, `tokio-rustls`, `rcgen`, `rusqlite` |
| **Intercept Queue** | Pauses outbound requests in real time before they reach the server, allowing you to **Forward** or **Drop** on demand. | `tokio::sync::oneshot` + `AtomicBool` |
| **Request Repeater** | Clones any captured request into an interactive editor to modify **Method**, **URL**, **Headers**, and **Body**, then replays it side-by-side. | `reqwest` (rustls-tls) + multi-line TUI editor |
| **Passive Security Auditor** | Automatically inspects every response for missing security headers (`HSTS`, `CSP`, `X-Frame-Options`, `X-Content-Type-Options`) and insecure `Set-Cookie` flags (`HttpOnly`, `Secure`). | Pure Rust passive rule scanner |

---

## Architecture & Data Flow

```mermaid
flowchart LR
    Client["Client<br/>(curl / Firefox)"] -->|HTTP / CONNECT| Proxy["proxy.rs<br/>TCP 127.0.0.1:8080"]
    Proxy -->|HTTPS Tunnel| TLS["tls.rs<br/>Local Root CA & Dynamic Certs"]
    TLS --> Gate{"Intercept<br/>Enabled?"}
    Proxy -->|Plain HTTP| Gate

    Gate -->|Yes: oneshot pause| UI["ui.rs<br/>Ratatui 4-Tab TUI"]
    UI -->|Forward| Upstream["repeater.rs<br/>Upstream HTTP Client"]
    UI -->|Drop| Dropped["403 Dropped"]
    Gate -->|No| Upstream

    Upstream <-->|Request / Response| Target["Target Server"]
    Upstream --> Auditor["auditor.rs<br/>Passive Header & Cookie Scan"]
    Auditor -->|mpsc event| UI
    UI <-->|Persist & Load| DB[("storage.rs<br/>SQLite: rustprox.db")]
```

### Concurrency Model

```mermaid
sequenceDiagram
    participant C as Client
    participant P as Proxy Task (Tokio)
    participant T as TUI Loop (Main Thread)
    participant S as Target Server

    C->>P: Send HTTP/HTTPS Request
    alt Intercept ON
        P->>T: ProxyEvent::InterceptRequest (oneshot::Sender)
        Note over P: Awaits decision without blocking other connections
        T-->>P: InterceptDecision::Forward / Drop
    end
    P->>S: Forward Request via reqwest
    S-->>P: HTTP Response
    P->>P: Run Passive Security Auditor
    P->>T: ProxyEvent::NewTransaction
    T->>T: Save to SQLite & Refresh UI
    P-->>C: Return Response
```

---

## Project Structure

```text
rustprox/
├── Cargo.toml           # Crate dependencies (tokio, hyper, rustls, rcgen, rusqlite, ratatui)
├── .gitignore           # Excludes target/, certs/, and rustprox.db
├── README.md            # Project documentation
├── assets/              # Optional screenshots for README
└── src/
    ├── main.rs          # Entry point: initializes SQLite, Root CA, proxy task & TUI loop
    ├── models.rs        # Shared data contracts (HttpTransaction, ProxyEvent, InterceptDecision)
    ├── proxy.rs         # Async TCP listener, HTTP/1.1 handler & HTTPS CONNECT tunneling
    ├── tls.rs           # Local Root CA generator & per-host cached TLS certificate signer
    ├── repeater.rs      # Upstream HTTP client & request replay engine
    ├── auditor.rs       # Passive security header & cookie flag analyzer
    ├── storage.rs       # SQLite persistence layer (auto-migration, save & load)
    └── ui.rs            # 4-tab Ratatui interface, filter bar & Repeater editor
```

---

## Quick Start

### Prerequisites (Ubuntu / Debian)

```bash
sudo apt update && sudo apt install -y build-essential
```

### Build & Run

```bash
git clone https://github.com/<USERNAME>/rustprox.git
cd rustprox
cargo run --release
```

On first launch, `rustprox` automatically creates:
- `certs/ca.crt` and `certs/ca.key` — Local Root CA for HTTPS interception.
- `rustprox.db` — Local SQLite database for traffic history.

### Test with `curl`

```bash
# Plain HTTP
curl -x http://127.0.0.1:8080 http://httpbin.org/get

# HTTPS (trusting the generated local Root CA)
curl --cacert certs/ca.crt -x http://127.0.0.1:8080 https://httpbin.org/get
```

### Configure Firefox (Isolated Test Profile Recommended)

1. Open **Settings -> Privacy & Security -> Certificates -> View Certificates -> Authorities -> Import...**
2. Select `certs/ca.crt` and enable **Trust this CA to identify websites**.
3. Open **Settings -> Network Settings -> Manual proxy configuration** and set HTTP & HTTPS Proxy to `127.0.0.1`, Port `8080`.

---

## Keybindings

### Global

| Key | Action |
| :--- | :--- |
| `Tab` or `1` - `4` | Switch between History, Intercept, Repeater, and Auditor tabs |
| `i` | Toggle Intercept mode (`ON` / `OFF`) |
| `q` | Quit and restore terminal state |

### History Tab (`1`)

| Key | Action |
| :--- | :--- |
| `j` / `k` or `Up` / `Down` | Navigate captured transactions |
| `/` | Filter by URL, HTTP method, status code, or audit warning |
| `Esc` | Clear active filter |
| `r` | Send selected request to Repeater |

### Intercept Tab (`2`)

| Key | Action |
| :--- | :--- |
| `f` | Forward paused request to target server |
| `d` | Drop paused request (`403 Forbidden`) |

### Repeater Tab (`3`)

| Key | Action |
| :--- | :--- |
| `m` | Cycle HTTP method (`GET` -> `POST` -> `PUT` -> `PATCH` -> `DELETE`) |
| `e` | Edit URL (`Enter` to save, `Esc` to cancel) |
| `h` | Edit Headers (`Ctrl+S` to save, `Enter` for new line) |
| `b` | Edit Body (`Ctrl+S` to save, `Tab` to indent) |
| `s` | Send modified request and inspect response |

---

## Security & Ethical Use

> [!WARNING]
> **Never commit `certs/` or `rustprox.db` to version control.** The local Root CA private key (`certs/ca.key`) must stay strictly on your local development machine, and `rustprox.db` may contain sensitive session cookies or authorization headers.

> [!NOTE]
> `rustprox` is intended exclusively for local debugging, learning network protocols, and passive security auditing of systems you own or have explicit written authorization to test.

--STILL IN DEVELOPING PROCESS--

---

## License

This project is licensed under the MIT License.
