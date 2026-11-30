use crate::models::HttpTransaction;
use anyhow::Result;
use rusqlite::{params, Connection};

pub struct Storage {
    conn: Connection,
}

impl Storage {
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS transactions (
                id INTEGER PRIMARY KEY,
                timestamp TEXT NOT NULL,
                method TEXT NOT NULL,
                url TEXT NOT NULL,
                status INTEGER,
                req_headers TEXT NOT NULL,
                req_body TEXT NOT NULL,
                res_headers TEXT NOT NULL,
                res_body TEXT NOT NULL,
                audit_warnings TEXT NOT NULL
            )",
            [],
        )?;
        Ok(Self { conn })
    }

    pub fn save(&self, tx: &HttpTransaction) -> Result<()> {
        let req_headers = serde_json::to_string(&tx.req_headers)?;
        let res_headers = serde_json::to_string(&tx.res_headers)?;
        let audit_warnings = serde_json::to_string(&tx.audit_warnings)?;

        self.conn.execute(
            "INSERT OR REPLACE INTO transactions (
                id, timestamp, method, url, status,
                req_headers, req_body, res_headers, res_body, audit_warnings
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                tx.id as i64,
                tx.timestamp,
                tx.method,
                tx.url,
                tx.status.map(|s| s as i64),
                req_headers,
                tx.req_body,
                res_headers,
                tx.res_body,
                audit_warnings
            ],
        )?;
        Ok(())
    }

    pub fn load_all(&self) -> Result<Vec<HttpTransaction>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, timestamp, method, url, status,
                    req_headers, req_body, res_headers, res_body, audit_warnings
             FROM transactions ORDER BY id ASC",
        )?;

        let rows = stmt.query_map([], |row| {
            let req_h_str: String = row.get(5)?;
            let res_h_str: String = row.get(7)?;
            let warn_str: String = row.get(9)?;
            let status: Option<i64> = row.get(4)?;

            Ok(HttpTransaction {
                id: row.get::<_, i64>(0)? as usize,
                timestamp: row.get(1)?,
                method: row.get(2)?,
                url: row.get(3)?,
                status: status.map(|s| s as u16),
                req_headers: serde_json::from_str(&req_h_str).unwrap_or_default(),
                req_body: row.get(6)?,
                res_headers: serde_json::from_str(&res_h_str).unwrap_or_default(),
                res_body: row.get(8)?,
                audit_warnings: serde_json::from_str(&warn_str).unwrap_or_default(),
            })
        })?;

        let mut list = Vec::new();
        for item in rows.flatten() {
            list.push(item);
        }
        Ok(list)
    }
}
