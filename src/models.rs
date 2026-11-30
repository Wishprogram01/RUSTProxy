use tokio::sync::oneshot;

#[derive(Debug, Clone)]
pub struct HttpTransaction {
    pub id: usize,
    pub timestamp: String,
    pub method: String,
    pub url: String,
    pub status: Option<u16>,
    pub req_headers: Vec<(String, String)>,
    pub req_body: String,
    pub res_headers: Vec<(String, String)>,
    pub res_body: String,
    pub audit_warnings: Vec<String>,
}

pub enum InterceptDecision {
    Forward(HttpTransaction),
    Drop,
}

pub enum ProxyEvent {
    NewTransaction(HttpTransaction),
    InterceptRequest {
        tx_data: HttpTransaction,
        responder: oneshot::Sender<InterceptDecision>,
    },
    RepeaterResult(Result<HttpTransaction, String>),
}
