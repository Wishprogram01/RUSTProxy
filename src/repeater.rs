use crate::auditor::audit_response;
use crate::models::HttpTransaction;
use anyhow::Result;
use chrono::Local;
use reqwest::header::{HeaderName, HeaderValue};
use reqwest::Method;

pub async fn send_request(tx: &HttpTransaction) -> Result<HttpTransaction> {
    // .no_proxy() penting supaya tidak berlaku gelung (loop) jika HTTP_PROXY diset di shell
    let client = reqwest::Client::builder().no_proxy().build()?;
    let method = Method::from_bytes(tx.method.as_bytes())?;

    let mut req_builder = client.request(method, &tx.url);

    for (k, v) in &tx.req_headers {
        if k.eq_ignore_ascii_case("host")
            || k.eq_ignore_ascii_case("content-length")
            || k.eq_ignore_ascii_case("proxy-connection")
        {
            continue;
        }
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            req_builder = req_builder.header(name, val);
        }
    }

    if !tx.req_body.is_empty() {
        req_builder = req_builder.body(tx.req_body.clone());
    }

    let response = req_builder.send().await?;
    let status = response.status().as_u16();
    let res_headers: Vec<(String, String)> = response
        .headers()
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
        .collect();

    let res_body = response.text().await.unwrap_or_default();
    let audit_warnings = audit_response(&res_headers);

    let mut updated = tx.clone();
    updated.timestamp = Local::now().format("%H:%M:%S").to_string();
    updated.status = Some(status);
    updated.res_headers = res_headers;
    updated.res_body = res_body;
    updated.audit_warnings = audit_warnings;

    Ok(updated)
}
