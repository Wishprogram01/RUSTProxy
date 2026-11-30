use crate::models::{HttpTransaction, InterceptDecision, ProxyEvent};
use crate::repeater::send_request;
use crate::tls::TlsManager;
use bytes::Bytes;
use chrono::Local;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;
use tokio_rustls::TlsAcceptor;

static NEXT_ID: AtomicUsize = AtomicUsize::new(1);
pub fn set_next_id(start: usize) {
    NEXT_ID.store(start, Ordering::SeqCst);
}


pub async fn run_proxy(
    addr: &str,
    event_tx: UnboundedSender<ProxyEvent>,
    intercept_enabled: Arc<AtomicBool>,
    tls_manager: Arc<TlsManager>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr).await?;

    loop {
        let (stream, _) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let event_tx = event_tx.clone();
        let intercept_enabled = intercept_enabled.clone();
        let tls_manager = tls_manager.clone();

        tokio::spawn(async move {
            let service = service_fn(move |req| {
                handle_request(
                    req,
                    event_tx.clone(),
                    intercept_enabled.clone(),
                    tls_manager.clone(),
                )
            });

            // .with_upgrades() wajib untuk menyokong HTTP CONNECT tunneling
            let _ = http1::Builder::new()
                .preserve_header_case(true)
                .serve_connection(io, service)
                .with_upgrades()
                .await;
        });
    }
}

async fn handle_request(
    req: Request<Incoming>,
    event_tx: UnboundedSender<ProxyEvent>,
    intercept_enabled: Arc<AtomicBool>,
    tls_manager: Arc<TlsManager>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    if req.method() == Method::CONNECT {
        return handle_connect(req, event_tx, intercept_enabled, tls_manager).await;
    }

    handle_http_request(req, event_tx, intercept_enabled, None).await
}

async fn handle_connect(
    req: Request<Incoming>,
    event_tx: UnboundedSender<ProxyEvent>,
    intercept_enabled: Arc<AtomicBool>,
    tls_manager: Arc<TlsManager>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    let host = req.uri().host().unwrap_or("localhost").to_string();
    let authority = req
        .uri()
        .authority()
        .map(|a| a.to_string())
        .unwrap_or_else(|| host.clone());

    tokio::spawn(async move {
        if let Ok(upgraded) = hyper::upgrade::on(req).await {
            if let Ok(server_config) = tls_manager.server_config_for_host(&host) {
                let acceptor = TlsAcceptor::from(server_config);
                if let Ok(tls_stream) = acceptor.accept(TokioIo::new(upgraded)).await {
                    let tls_io = TokioIo::new(tls_stream);
                    let service = service_fn(move |inner_req| {
                        handle_http_request(
                            inner_req,
                            event_tx.clone(),
                            intercept_enabled.clone(),
                            Some(authority.clone()),
                        )
                    });

                    let _ = http1::Builder::new()
                        .preserve_header_case(true)
                        .serve_connection(tls_io, service)
                        .await;
                }
            }
        }
    });

    // Balas 200 OK supaya klien (curl/Firefox) memulakan TLS handshake
    Ok(Response::new(Full::new(Bytes::new())))
}

async fn handle_http_request(
    req: Request<Incoming>,
    event_tx: UnboundedSender<ProxyEvent>,
    intercept_enabled: Arc<AtomicBool>,
    https_authority: Option<String>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
    let (parts, body) = req.into_parts();
    let body_bytes = body.collect().await?.to_bytes();
    let req_body = String::from_utf8_lossy(&body_bytes).to_string();

    let req_headers: Vec<(String, String)> = parts
        .headers
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
        .collect();

    let url = if parts.uri.scheme().is_some() {
        parts.uri.to_string()
    } else if let Some(auth) = https_authority {
        format!("https://{}{}", auth, parts.uri)
    } else {
        let host = req_headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("host"))
            .map(|(_, v)| v.as_str())
            .unwrap_or("localhost");
        format!("http://{}{}", host, parts.uri)
    };

    let mut tx_data = HttpTransaction {
        id,
        timestamp: Local::now().format("%H:%M:%S").to_string(),
        method: parts.method.to_string(),
        url,
        status: None,
        req_headers,
        req_body,
        res_headers: Vec::new(),
        res_body: String::new(),
        audit_warnings: Vec::new(),
    };

    // Modul 2: Intercept (Pause & tunggu keputusan UI)
    if intercept_enabled.load(Ordering::SeqCst) {
        let (resp_tx, resp_rx) = oneshot::channel();
        let _ = event_tx.send(ProxyEvent::InterceptRequest {
            tx_data: tx_data.clone(),
            responder: resp_tx,
        });

        match resp_rx.await {
            Ok(InterceptDecision::Forward(modified)) => tx_data = modified,
            _ => {
                return Ok(Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .body(Full::new(Bytes::from("Request dibuang (Dropped) oleh Proxy.")))
                    .unwrap());
            }
        }
    }

    match send_request(&tx_data).await {
        Ok(completed_tx) => {
            let _ = event_tx.send(ProxyEvent::NewTransaction(completed_tx.clone()));

            let mut builder = Response::builder().status(completed_tx.status.unwrap_or(200));

            for (k, v) in &completed_tx.res_headers {
                if k.eq_ignore_ascii_case("transfer-encoding")
                    || k.eq_ignore_ascii_case("content-length")
                    || k.eq_ignore_ascii_case("connection")
                {
                    continue;
                }
                builder = builder.header(k.as_str(), v.as_str());
            }

            Ok(builder
                .body(Full::new(Bytes::from(completed_tx.res_body)))
                .unwrap())
        }
        Err(e) => Ok(Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Full::new(Bytes::from(format!("Proxy Error: {}", e))))
            .unwrap()),
    }
}
