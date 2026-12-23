//! Zero-dependency local HTTP/1.1 server serving the embedded `kvforge` Web Studio UI.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::bench::{run_benchmark, BenchConfig, BenchReport};
use crate::engine::{Engine, Snapshot};
use crate::error::Result;
use crate::types::{EngineStats, TableMeta, VerifyReport, WriteBatch};

const INDEX_HTML: &str = include_str!("web/index.html");
const FAVICON_SVG: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#22d3ee"/><stop offset="1" stop-color="#8b5cf6"/></linearGradient></defs><rect width="32" height="32" rx="8" fill="#0d111a"/><path d="M16 5 26 10.8v10.4L16 27 6 21.2V10.8z" fill="none" stroke="url(#g)" stroke-width="2.2"/><path d="M16 11v10M11 13.8l5 2.9 5-2.9" fill="none" stroke="#e2e8f0" stroke-width="2" stroke-linecap="round"/></svg>"##;
const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

/// Configuration options for [`serve`].
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub open_browser: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 7878,
            open_browser: true,
        }
    }
}

struct NamedSnapshot {
    label: String,
    created_at_ms: u64,
    snapshot: Snapshot,
}

struct AppState {
    engine: Engine,
    snapshots: Mutex<SnapshotRegistry>,
    last_verify: Mutex<Option<VerifyReport>>,
    version: &'static str,
}

struct SnapshotRegistry {
    next_id: u64,
    items: HashMap<u64, NamedSnapshot>,
}

/// Start the embedded Web Studio HTTP server and block until interrupted.
pub fn serve(engine: Engine, config: &ServerConfig) -> Result<()> {
    let addr = format!("{}:{}", config.host, config.port);
    let listener = TcpListener::bind(&addr)?;
    let actual_port = listener.local_addr()?.port();
    let display_host = if config.host == "0.0.0.0" {
        "127.0.0.1"
    } else {
        config.host.as_str()
    };
    let url = format!("http://{display_host}:{actual_port}");

    println!("kvforge Web Studio v{}", env!("CARGO_PKG_VERSION"));
    println!("  Database: {}", engine.path().display());
    println!("  UI URL:   {url}");
    println!("  Press Ctrl+C to stop.");
    let _ = std::io::stdout().flush();

    if config.open_browser {
        try_open_browser(&url);
    }

    let state = Arc::new(AppState {
        engine,
        snapshots: Mutex::new(SnapshotRegistry {
            next_id: 1,
            items: HashMap::new(),
        }),
        last_verify: Mutex::new(None),
        version: env!("CARGO_PKG_VERSION"),
    });

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let shared = Arc::clone(&state);
                thread::spawn(move || {
                    let _ = handle_connection(stream, &shared);
                });
            }
            Err(err) => {
                eprintln!("accept error: {err}");
            }
        }
    }
    Ok(())
}

fn try_open_browser(url: &str) {
    #[cfg(target_os = "windows")]
    let _ = Command::new("cmd").args(["/C", "start", "", url]).spawn();
    #[cfg(target_os = "macos")]
    let _ = Command::new("open").arg(url).spawn();
    #[cfg(target_os = "linux")]
    let _ = Command::new("xdg-open").arg(url).spawn();
}

struct HttpRequest {
    method: String,
    path: String,
    query: HashMap<String, String>,
    body: Vec<u8>,
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    content_type: &'static str,
    extra_headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(status: u16, body: String) -> Self {
        Self {
            status,
            reason: status_reason(status),
            content_type: "application/json; charset=utf-8",
            extra_headers: Vec::new(),
            body: body.into_bytes(),
        }
    }

    fn json_ok(body: String) -> Self {
        Self::json(200, body)
    }

    fn json_err(status: u16, msg: impl AsRef<str>) -> Self {
        Self::json(
            status,
            format!(r#"{{"error":"{}"}}"#, json_escape(msg.as_ref())),
        )
    }
}

fn status_reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        500 => "Internal Server Error",
        _ => "Error",
    }
}

fn handle_connection(stream: TcpStream, state: &AppState) -> std::io::Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;

    let response = match read_request(&mut reader) {
        Ok(Some(req)) => route(&req, state),
        Ok(None) => return Ok(()),
        Err(ReadErr::TooLarge) => HttpResponse::json_err(413, "request body too large"),
        Err(ReadErr::Bad(msg)) => HttpResponse::json_err(400, msg),
    };

    write_response(&mut writer, &response)
}

enum ReadErr {
    TooLarge,
    Bad(String),
}

fn read_request<R: BufRead>(reader: &mut R) -> std::result::Result<Option<HttpRequest>, ReadErr> {
    let mut line = String::new();
    let n = reader
        .read_line(&mut line)
        .map_err(|e| ReadErr::Bad(e.to_string()))?;
    if n == 0 {
        return Ok(None);
    }
    let line_trim = line.trim_end_matches(['\r', '\n']);
    let mut parts = line_trim.split_whitespace();
    let (Some(method), Some(target), Some(_version)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(ReadErr::Bad("malformed HTTP request line".to_string()));
    };

    let mut total_header_bytes = line.len();
    let mut content_length = 0usize;
    loop {
        let mut hline = String::new();
        let hn = reader
            .read_line(&mut hline)
            .map_err(|e| ReadErr::Bad(e.to_string()))?;
        if hn == 0 {
            return Err(ReadErr::Bad("unexpected EOF in headers".to_string()));
        }
        total_header_bytes += hn;
        if total_header_bytes > MAX_HEADER_BYTES {
            return Err(ReadErr::TooLarge);
        }
        let htrim = hline.trim_end_matches(['\r', '\n']);
        if htrim.is_empty() {
            break;
        }
        if let Some((name, val)) = htrim.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_length = val
                    .trim()
                    .parse::<usize>()
                    .map_err(|_| ReadErr::Bad("invalid Content-Length".to_string()))?;
                if content_length > MAX_BODY_BYTES {
                    return Err(ReadErr::TooLarge);
                }
            }
        }
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader
            .read_exact(&mut body)
            .map_err(|e| ReadErr::Bad(format!("incomplete request body: {e}")))?;
    }

    let (raw_path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };
    let path = percent_decode(raw_path);
    let mut query = HashMap::new();
    for pair in raw_query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        query.insert(percent_decode(k), percent_decode(v));
    }

    Ok(Some(HttpRequest {
        method: method.to_string(),
        path,
        query,
        body,
    }))
}

fn write_response(stream: &mut TcpStream, resp: &HttpResponse) -> std::io::Result<()> {
    let mut header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n",
        resp.status,
        resp.reason,
        resp.content_type,
        resp.body.len()
    );
    for (k, v) in &resp.extra_headers {
        header.push_str(k);
        header.push_str(": ");
        header.push_str(v);
        header.push_str("\r\n");
    }
    header.push_str("\r\n");
    stream.write_all(header.as_bytes())?;
    stream.write_all(&resp.body)?;
    stream.flush()
}

fn route(req: &HttpRequest, state: &AppState) -> HttpResponse {
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") | ("GET", "/index.html") => HttpResponse {
            status: 200,
            reason: "OK",
            content_type: "text/html; charset=utf-8",
            extra_headers: Vec::new(),
            body: INDEX_HTML.as_bytes().to_vec(),
        },
        ("GET", "/favicon.svg") => HttpResponse {
            status: 200,
            reason: "OK",
            content_type: "image/svg+xml",
            extra_headers: Vec::new(),
            body: FAVICON_SVG.as_bytes().to_vec(),
        },
        ("GET", "/api/state") => api_state(state),
        ("GET", "/api/keys") => api_list_keys(req, state),
        ("GET", "/api/export") => api_export(state),
        ("POST", "/api/kv") => api_put_kv(req, state),
        ("DELETE", "/api/kv") => api_delete_kv(req, state),
        ("POST", "/api/batch") => api_batch(req, state),
        ("POST", "/api/seed") => api_seed(req, state),
        ("POST", "/api/flush") => match state.engine.flush() {
            Ok(()) => api_state(state),
            Err(e) => HttpResponse::json_err(500, e.to_string()),
        },
        ("POST", "/api/compact") => match state.engine.compact_all() {
            Ok(()) => api_state(state),
            Err(e) => HttpResponse::json_err(500, e.to_string()),
        },
        ("POST", "/api/verify") => api_verify(state),
        ("POST", "/api/bench") => api_bench(req),
        ("POST", "/api/exec") => api_exec(req, state),
        ("GET", "/api/snapshots") => api_list_snapshots(state),
        ("POST", "/api/snapshots") => api_create_snapshot(req, state),
        ("DELETE", path) if path.starts_with("/api/snapshots/") => {
            let id_str = &path["/api/snapshots/".len()..];
            api_delete_snapshot(id_str, state)
        }
        (_, path) if path.starts_with("/api/") => {
            HttpResponse::json_err(404, format!("unknown endpoint: {} {path}", req.method))
        }
        _ => HttpResponse::json_err(404, "not found"),
    }
}

fn api_state(state: &AppState) -> HttpResponse {
    let stats = match state.engine.stats() {
        Ok(s) => s,
        Err(e) => return HttpResponse::json_err(500, e.to_string()),
    };
    let tables = match state.engine.table_metas() {
        Ok(t) => t,
        Err(e) => return HttpResponse::json_err(500, e.to_string()),
    };
    let snapshots_json = snapshots_to_json(state);
    let verify_json = match state.last_verify.lock() {
        Ok(g) => match &*g {
            Some(r) => verify_to_json(r),
            None => "null".to_string(),
        },
        Err(_) => "null".to_string(),
    };
    let opts = state.engine.options();
    let db_path = state.engine.path().display().to_string();
    let tables_json: Vec<String> = tables.iter().map(table_meta_to_json).collect();

    HttpResponse::json_ok(format!(
        r#"{{"version":"{}","db_path":"{}","config":{{"memtable_max_bytes":{},"block_size_bytes":{},"bloom_bits_per_key":{},"l0_compaction_trigger":{},"level_base_bytes":{},"level_size_multiplier":{},"max_levels":{}}},"stats":{},"tables":[{}],"snapshots":{},"last_verify":{}}}"#,
        json_escape(state.version),
        json_escape(&db_path),
        opts.memtable_max_bytes,
        opts.block_size_bytes,
        opts.bloom_bits_per_key,
        opts.l0_compaction_trigger,
        opts.level_base_bytes,
        opts.level_size_multiplier,
        opts.max_levels,
        stats_to_json(&stats),
        tables_json.join(","),
        snapshots_json,
        verify_json
    ))
}

fn api_list_keys(req: &HttpRequest, state: &AppState) -> HttpResponse {
    let prefix = req
        .query
        .get("prefix")
        .map(String::as_str)
        .unwrap_or("")
        .to_string();
    let start = req
        .query
        .get("start")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let limit = req
        .query
        .get("limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100)
        .clamp(1, 500);
    let snap_id = req
        .query
        .get("snapshot")
        .and_then(|s| s.parse::<u64>().ok());

    let fetch_limit = limit + 1;
    let (rows_res, snap_seq) = if let Some(id) = snap_id {
        let reg = match state.snapshots.lock() {
            Ok(r) => r,
            Err(_) => return HttpResponse::json_err(500, "snapshot lock poisoned"),
        };
        let Some(entry) = reg.items.get(&id) else {
            return HttpResponse::json_err(404, format!("snapshot #{id} not found"));
        };
        let res = if !prefix.is_empty() {
            entry
                .snapshot
                .scan_prefix(prefix.as_bytes(), Some(fetch_limit))
        } else {
            entry
                .snapshot
                .scan(start.map(str::as_bytes), None, Some(fetch_limit))
        };
        (res, Some(entry.snapshot.sequence()))
    } else {
        let res = if !prefix.is_empty() {
            state
                .engine
                .scan_prefix(prefix.as_bytes(), Some(fetch_limit))
        } else {
            state
                .engine
                .scan(start.map(str::as_bytes), None, Some(fetch_limit))
        };
        (res, None)
    };

    let mut rows = match rows_res {
        Ok(r) => r,
        Err(e) => return HttpResponse::json_err(500, e.to_string()),
    };
    let has_more = rows.len() > limit;
    if has_more {
        rows.truncate(limit);
    }

    let items: Vec<String> = rows
        .iter()
        .map(|(k, v)| {
            format!(
                r#"{{"key":"{}","value":"{}","size":{}}}"#,
                json_escape(&String::from_utf8_lossy(k)),
                json_escape(&String::from_utf8_lossy(v)),
                v.len()
            )
        })
        .collect();

    let seq_json = match snap_seq {
        Some(s) => s.to_string(),
        None => "null".to_string(),
    };
    HttpResponse::json_ok(format!(
        r#"{{"keys":[{}],"count":{},"has_more":{},"snapshot_seq":{}}}"#,
        items.join(","),
        rows.len(),
        has_more,
        seq_json
    ))
}

fn api_export(state: &AppState) -> HttpResponse {
    let rows = match state.engine.scan(None, None, Some(100_000)) {
        Ok(r) => r,
        Err(e) => return HttpResponse::json_err(500, e.to_string()),
    };
    let mut out = String::from("{\n");
    for (idx, (k, v)) in rows.iter().enumerate() {
        if idx > 0 {
            out.push_str(",\n");
        }
        out.push_str(&format!(
            "  \"{}\": \"{}\"",
            json_escape(&String::from_utf8_lossy(k)),
            json_escape(&String::from_utf8_lossy(v))
        ));
    }
    out.push_str("\n}\n");
    HttpResponse {
        status: 200,
        reason: "OK",
        content_type: "application/json; charset=utf-8",
        extra_headers: vec![(
            "Content-Disposition",
            "attachment; filename=\"kvforge-export.json\"".to_string(),
        )],
        body: out.into_bytes(),
    }
}

fn api_put_kv(req: &HttpRequest, state: &AppState) -> HttpResponse {
    let obj = match parse_json_body(&req.body) {
        Ok(v) => v,
        Err(e) => return HttpResponse::json_err(400, e),
    };
    let Some(key) = obj.get_str("key") else {
        return HttpResponse::json_err(400, "missing string field 'key'");
    };
    if key.is_empty() {
        return HttpResponse::json_err(400, "key must not be empty");
    }
    let Some(value) = obj.get_str("value") else {
        return HttpResponse::json_err(400, "missing string field 'value'");
    };
    if let Err(e) = state.engine.put(key.as_bytes(), value.as_bytes()) {
        return HttpResponse::json_err(500, e.to_string());
    }
    HttpResponse::json_ok(format!(r#"{{"ok":true,"key":"{}"}}"#, json_escape(key)))
}

fn api_delete_kv(req: &HttpRequest, state: &AppState) -> HttpResponse {
    let Some(key) = req.query.get("key") else {
        return HttpResponse::json_err(400, "missing query parameter 'key'");
    };
    if key.is_empty() {
        return HttpResponse::json_err(400, "key must not be empty");
    }
    if let Err(e) = state.engine.delete(key.as_bytes()) {
        return HttpResponse::json_err(500, e.to_string());
    }
    HttpResponse::json_ok(format!(r#"{{"ok":true,"deleted":"{}"}}"#, json_escape(key)))
}

fn api_batch(req: &HttpRequest, state: &AppState) -> HttpResponse {
    let obj = match parse_json_body(&req.body) {
        Ok(v) => v,
        Err(e) => return HttpResponse::json_err(400, e),
    };
    let Some(ops_arr) = obj.get_array("ops") else {
        return HttpResponse::json_err(400, "missing array field 'ops'");
    };
    let mut batch = WriteBatch::new();
    for item in ops_arr {
        let op = item.get_str("op").unwrap_or("put");
        let Some(key) = item.get_str("key") else {
            return HttpResponse::json_err(400, "each batch op requires 'key'");
        };
        if key.is_empty() {
            return HttpResponse::json_err(400, "batch key must not be empty");
        }
        match op {
            "put" | "set" => {
                let value = item.get_str("value").unwrap_or("");
                batch.put(key.as_bytes(), value.as_bytes());
            }
            "delete" | "del" => {
                batch.delete(key.as_bytes());
            }
            other => {
                return HttpResponse::json_err(400, format!("unknown batch op '{other}'"));
            }
        }
    }
    let count = batch.len();
    if let Err(e) = state.engine.write(batch) {
        return HttpResponse::json_err(500, e.to_string());
    }
    HttpResponse::json_ok(format!(r#"{{"ok":true,"applied":{count}}}"#))
}

fn api_seed(req: &HttpRequest, state: &AppState) -> HttpResponse {
    let (count, flush_end) = match parse_json_body(&req.body) {
        Ok(v) => (
            v.get_u64("count").unwrap_or(1500).clamp(50, 20_000) as usize,
            v.get_bool("flush").unwrap_or(true),
        ),
        Err(_) => (1500usize, true),
    };

    let names = [
        "alice", "bob", "carol", "dmitry", "elena", "felix", "ivan", "mira", "nina", "omar",
        "sasha", "vera",
    ];
    let regions = ["eu-central", "us-east", "ap-south", "ru-msk"];
    let statuses = ["paid", "shipped", "pending", "delivered"];
    let base_ts = now_ms() / 1000;
    let start_idx = state.engine.stats().map(|s| s.seq).unwrap_or(0);

    let mut batch = WriteBatch::new();
    for i in 0..count {
        let id = start_idx + i as u64 + 1;
        match i % 5 {
            0 => {
                let name = names[i % names.len()];
                let region = regions[i % regions.len()];
                let key = format!("users:{id:05}");
                let val = format!(
                    r#"{{"id":{id},"name":"{name}_{id}","email":"{name}{id}@example.dev","region":"{region}","plan":"{}"}}"#,
                    if i % 3 == 0 { "pro" } else { "free" }
                );
                batch.put(key.into_bytes(), val.into_bytes());
            }
            1 => {
                let status = statuses[i % statuses.len()];
                let amount = 19 + (i * 37 % 480);
                let key = format!("orders:{id:05}");
                let val = format!(
                    r#"{{"order_id":{id},"user_id":{},"amount_usd":{amount}.99,"status":"{status}","items":{}}}"#,
                    id.saturating_sub(1),
                    1 + (i % 5)
                );
                batch.put(key.into_bytes(), val.into_bytes());
            }
            2 => {
                let key = format!("sessions:tok_{id:05}");
                let val = format!(
                    r#"{{"token":"tok_{id:05}","ttl":3600,"created_at":{},"ip":"10.0.{}.{}"}}"#,
                    base_ts + i as u64,
                    (i / 254) % 255,
                    1 + (i % 254)
                );
                batch.put(key.into_bytes(), val.into_bytes());
            }
            3 => {
                let key = format!("metrics:cpu:{id:05}");
                let val = format!(
                    r#"{{"node":"srv-{:02}","cpu_pct":{:.1},"mem_mb":{},"p99_ms":{:.2}}}"#,
                    1 + (i % 12),
                    12.5 + ((i * 19 % 75) as f64),
                    512 + (i * 64 % 3584),
                    1.2 + ((i * 13 % 90) as f64) / 10.0
                );
                batch.put(key.into_bytes(), val.into_bytes());
            }
            _ => {
                let key = format!("config:feature_{:03}", i % 120);
                let val = format!(
                    r#"{{"enabled":{},"rollout_pct":{},"updated_seq":{id},"owner":"platform"}}"#,
                    i % 2 == 0,
                    (i * 10) % 101
                );
                batch.put(key.into_bytes(), val.into_bytes());
            }
        }
        if batch.len() >= 150 {
            if let Err(e) = state.engine.write(std::mem::take(&mut batch)) {
                return HttpResponse::json_err(500, e.to_string());
            }
        }
    }
    if !batch.is_empty() {
        if let Err(e) = state.engine.write(batch) {
            return HttpResponse::json_err(500, e.to_string());
        }
    }
    if flush_end {
        if let Err(e) = state.engine.flush() {
            return HttpResponse::json_err(500, e.to_string());
        }
    }

    api_state(state)
}

fn api_verify(state: &AppState) -> HttpResponse {
    match state.engine.verify() {
        Ok(report) => {
            let body = verify_to_json(&report);
            if let Ok(mut g) = state.last_verify.lock() {
                *g = Some(report);
            }
            HttpResponse::json_ok(body)
        }
        Err(e) => HttpResponse::json_err(500, e.to_string()),
    }
}

fn api_bench(req: &HttpRequest) -> HttpResponse {
    let (ops, value_size) = match parse_json_body(&req.body) {
        Ok(v) => (
            v.get_u64("ops").unwrap_or(20_000).clamp(100, 100_000) as usize,
            v.get_u64("value_size").unwrap_or(128).clamp(8, 16_384) as usize,
        ),
        Err(_) => (20_000usize, 128usize),
    };
    let tmp = std::env::temp_dir().join(format!(
        "kvforge-ui-bench-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp);
    let cfg = BenchConfig {
        ops,
        value_size,
        ..BenchConfig::default()
    };
    let res = run_benchmark(&tmp, &cfg);
    let _ = std::fs::remove_dir_all(&tmp);
    match res {
        Ok(report) => HttpResponse::json_ok(bench_to_json(&report)),
        Err(e) => HttpResponse::json_err(500, e.to_string()),
    }
}

fn api_list_snapshots(state: &AppState) -> HttpResponse {
    HttpResponse::json_ok(format!(r#"{{"snapshots":{}}}"#, snapshots_to_json(state)))
}

fn api_create_snapshot(req: &HttpRequest, state: &AppState) -> HttpResponse {
    let label = parse_json_body(&req.body)
        .ok()
        .and_then(|v| v.get_str("label").map(String::from))
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "snapshot".to_string());

    let snapshot = match state.engine.snapshot() {
        Ok(s) => s,
        Err(e) => return HttpResponse::json_err(500, e.to_string()),
    };
    let seq = snapshot.sequence();
    let created_at_ms = now_ms();
    let id = {
        let mut reg = match state.snapshots.lock() {
            Ok(r) => r,
            Err(_) => return HttpResponse::json_err(500, "snapshot lock poisoned"),
        };
        let id = reg.next_id;
        reg.next_id += 1;
        reg.items.insert(
            id,
            NamedSnapshot {
                label: label.clone(),
                created_at_ms,
                snapshot,
            },
        );
        id
    };

    HttpResponse::json(
        201,
        format!(
            r#"{{"id":{id},"label":"{}","seq":{seq},"created_at_ms":{created_at_ms}}}"#,
            json_escape(&label)
        ),
    )
}

fn api_delete_snapshot(id_str: &str, state: &AppState) -> HttpResponse {
    let Ok(id) = id_str.parse::<u64>() else {
        return HttpResponse::json_err(400, "invalid snapshot id");
    };
    let removed = match state.snapshots.lock() {
        Ok(mut reg) => reg.items.remove(&id).is_some(),
        Err(_) => return HttpResponse::json_err(500, "snapshot lock poisoned"),
    };
    if !removed {
        return HttpResponse::json_err(404, format!("snapshot #{id} not found"));
    }
    HttpResponse::json_ok(format!(r#"{{"ok":true,"released":{id}}}"#))
}

fn api_exec(req: &HttpRequest, state: &AppState) -> HttpResponse {
    let obj = match parse_json_body(&req.body) {
        Ok(v) => v,
        Err(e) => return HttpResponse::json_err(400, e),
    };
    let Some(command) = obj.get_str("command") else {
        return HttpResponse::json_err(400, "missing string field 'command'");
    };
    let (ok, output) = exec_command(&state.engine, command);
    HttpResponse::json_ok(format!(
        r#"{{"ok":{ok},"output":"{}"}}"#,
        json_escape(&output)
    ))
}

fn exec_command(engine: &Engine, input: &str) -> (bool, String) {
    let tokens = tokenize(input);
    if tokens.is_empty() {
        return (true, String::new());
    }
    let cmd = tokens[0].to_ascii_uppercase();
    match cmd.as_str() {
        "HELP" => (
            true,
            [
                "SET <key> <value>    Insert or overwrite a key",
                "GET <key>            Read a key",
                "DEL <key>            Delete a key (MVCC tombstone)",
                "SCAN [start] [end]   List up to 100 keys in [start, end)",
                "PREFIX <prefix>      List up to 100 keys matching prefix",
                "FLUSH                Flush MemTable to L0 SSTable",
                "COMPACT              Compact all eligible levels",
                "STATS                Show LSM storage stats",
                "VERIFY               Verify WAL, MANIFEST, and SSTable CRCs",
            ]
            .join("\n"),
        ),
        "SET" | "PUT" => {
            if tokens.len() != 3 {
                return (false, "usage: SET <key> <value>".to_string());
            }
            match engine.put(tokens[1].as_bytes(), tokens[2].as_bytes()) {
                Ok(()) => (true, "OK".to_string()),
                Err(e) => (false, format!("error: {e}")),
            }
        }
        "GET" => {
            if tokens.len() != 2 {
                return (false, "usage: GET <key>".to_string());
            }
            match engine.get(tokens[1].as_bytes()) {
                Ok(Some(v)) => (true, String::from_utf8_lossy(&v).into_owned()),
                Ok(None) => (true, "(nil)".to_string()),
                Err(e) => (false, format!("error: {e}")),
            }
        }
        "DEL" | "DELETE" => {
            if tokens.len() != 2 {
                return (false, "usage: DEL <key>".to_string());
            }
            match engine.delete(tokens[1].as_bytes()) {
                Ok(()) => (true, "OK".to_string()),
                Err(e) => (false, format!("error: {e}")),
            }
        }
        "SCAN" => {
            let start = tokens.get(1).map(|s| s.as_bytes());
            let end = tokens.get(2).map(|s| s.as_bytes());
            match engine.scan(start, end, Some(100)) {
                Ok(rows) if rows.is_empty() => (true, "(empty)".to_string()),
                Ok(rows) => (
                    true,
                    rows.iter()
                        .map(|(k, v)| {
                            format!(
                                "{} = {}",
                                String::from_utf8_lossy(k),
                                String::from_utf8_lossy(v)
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                Err(e) => (false, format!("error: {e}")),
            }
        }
        "PREFIX" => {
            if tokens.len() != 2 {
                return (false, "usage: PREFIX <prefix>".to_string());
            }
            match engine.scan_prefix(tokens[1].as_bytes(), Some(100)) {
                Ok(rows) if rows.is_empty() => (true, "(empty)".to_string()),
                Ok(rows) => (
                    true,
                    rows.iter()
                        .map(|(k, v)| {
                            format!(
                                "{} = {}",
                                String::from_utf8_lossy(k),
                                String::from_utf8_lossy(v)
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                Err(e) => (false, format!("error: {e}")),
            }
        }
        "FLUSH" => match engine.flush() {
            Ok(()) => (true, "OK (MemTable flushed to L0)".to_string()),
            Err(e) => (false, format!("error: {e}")),
        },
        "COMPACT" => match engine.compact_all() {
            Ok(()) => match engine.stats() {
                Ok(s) => (
                    true,
                    format!(
                        "OK ({} SSTables, {} bytes, {} compactions total)",
                        s.total_sst_tables, s.total_sst_bytes, s.compactions
                    ),
                ),
                Err(e) => (false, format!("error: {e}")),
            },
            Err(e) => (false, format!("error: {e}")),
        },
        "STATS" => match engine.stats() {
            Ok(s) => (
                true,
                format!(
                    "seq={} | memtable={} ({} B) | wal={} B | sst={} ({} B) | flushes={} | compactions={} | write_amp={:.2}x | bloom_skip={:.1}% (FP {:.2}%)",
                    s.seq,
                    s.memtable_entries,
                    s.memtable_bytes,
                    s.wal_bytes,
                    s.total_sst_tables,
                    s.total_sst_bytes,
                    s.flushes,
                    s.compactions,
                    s.write_amplification(),
                    s.bloom_skip_rate() * 100.0,
                    s.bloom_false_positive_rate() * 100.0
                ),
            ),
            Err(e) => (false, format!("error: {e}")),
        },
        "VERIFY" => match engine.verify() {
            Ok(r) if r.is_ok() => (
                true,
                format!(
                    "INTEGRITY OK — wal_frames={} tables={} blocks={} entries={}",
                    r.wal_frames_checked, r.tables_checked, r.blocks_checked, r.entries_checked
                ),
            ),
            Ok(r) => (false, format!("INTEGRITY FAILED — {}", r.errors.join("; "))),
            Err(e) => (false, format!("error: {e}")),
        },
        other => (false, format!("unknown command '{other}' (type HELP)")),
    }
}

fn snapshots_to_json(state: &AppState) -> String {
    let Ok(reg) = state.snapshots.lock() else {
        return "[]".to_string();
    };
    let mut ids: Vec<u64> = reg.items.keys().copied().collect();
    ids.sort_unstable();
    let items: Vec<String> = ids
        .into_iter()
        .map(|id| {
            let s = &reg.items[&id];
            format!(
                r#"{{"id":{id},"label":"{}","seq":{},"created_at_ms":{}}}"#,
                json_escape(&s.label),
                s.snapshot.sequence(),
                s.created_at_ms
            )
        })
        .collect();
    format!("[{}]", items.join(","))
}

fn table_meta_to_json(t: &TableMeta) -> String {
    format!(
        r#"{{"file_id":{},"level":{},"file_size":{},"entry_count":{},"min_seq":{},"max_seq":{},"min_key":"{}","max_key":"{}"}}"#,
        t.file_id,
        t.level,
        t.file_size,
        t.entry_count,
        t.min_seq,
        t.max_seq,
        json_escape(&String::from_utf8_lossy(&t.min_key)),
        json_escape(&String::from_utf8_lossy(&t.max_key))
    )
}

fn stats_to_json(stats: &EngineStats) -> String {
    let levels: Vec<String> = stats
        .levels
        .iter()
        .map(|l| {
            format!(
                r#"{{"level":{},"table_count":{},"total_bytes":{},"entry_count":{}}}"#,
                l.level, l.table_count, l.total_bytes, l.entry_count
            )
        })
        .collect();
    format!(
        r#"{{"seq":{},"memtable_entries":{},"memtable_bytes":{},"wal_bytes":{},"active_snapshots":{},"total_sst_tables":{},"total_sst_bytes":{},"flushes":{},"compactions":{},"bytes_written_user":{},"bytes_written_disk":{},"write_amplification":{:.4},"bloom_checks":{},"bloom_skips":{},"bloom_false_positives":{},"bloom_skip_rate":{:.4},"bloom_false_positive_rate":{:.4},"wal_truncated_bytes":{},"levels":[{}]}}"#,
        stats.seq,
        stats.memtable_entries,
        stats.memtable_bytes,
        stats.wal_bytes,
        stats.active_snapshots,
        stats.total_sst_tables,
        stats.total_sst_bytes,
        stats.flushes,
        stats.compactions,
        stats.bytes_written_user,
        stats.bytes_written_disk,
        stats.write_amplification(),
        stats.bloom_checks,
        stats.bloom_skips,
        stats.bloom_false_positives,
        stats.bloom_skip_rate(),
        stats.bloom_false_positive_rate(),
        stats.wal_truncated_bytes,
        levels.join(",")
    )
}

fn verify_to_json(report: &VerifyReport) -> String {
    let errs: Vec<String> = report
        .errors
        .iter()
        .map(|e| format!("\"{}\"", json_escape(e)))
        .collect();
    format!(
        r#"{{"ok":{},"wal_frames_checked":{},"tables_checked":{},"blocks_checked":{},"entries_checked":{},"errors":[{}]}}"#,
        report.is_ok(),
        report.wal_frames_checked,
        report.tables_checked,
        report.blocks_checked,
        report.entries_checked,
        errs.join(",")
    )
}

fn bench_to_json(report: &BenchReport) -> String {
    let phases: Vec<String> = report
        .phases
        .iter()
        .map(|p| {
            format!(
                r#"{{"name":"{}","ops":{},"elapsed_ms":{:.3},"ops_per_sec":{:.1},"mb_per_sec":{:.3},"p50_us":{:.2},"p95_us":{:.2},"p99_us":{:.2}}}"#,
                json_escape(p.name),
                p.ops,
                p.elapsed_ms,
                p.ops_per_sec,
                p.mb_per_sec,
                p.p50_us,
                p.p95_us,
                p.p99_us
            )
        })
        .collect();
    format!(
        r#"{{"ops":{},"value_size":{},"flushes":{},"compactions":{},"total_sst_tables":{},"total_sst_bytes":{},"write_amplification":{:.4},"bloom_checks":{},"bloom_skips":{},"bloom_skip_rate":{:.4},"bloom_false_positive_rate":{:.4},"phases":[{}]}}"#,
        report.ops,
        report.value_size,
        report.flushes,
        report.compactions,
        report.total_sst_tables,
        report.total_sst_bytes,
        report.write_amplification,
        report.bloom_checks,
        report.bloom_skips,
        report.bloom_skip_rate,
        report.bloom_false_positive_rate,
        phases.join(",")
    )
}

pub(crate) fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((h << 4) | l);
                i += 3;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn tokenize(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for ch in input.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }
        if ch == '\\' && quote.is_some() {
            escaped = true;
            continue;
        }
        if let Some(q) = quote {
            if ch == q {
                quote = None;
            } else {
                current.push(ch);
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            quote = Some(ch);
        } else if ch.is_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
        } else {
            current.push(ch);
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// --- Minimal zero-dependency recursive-descent JSON parser ---

#[derive(Debug, Clone, PartialEq)]
enum JsonValue {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Array(Vec<JsonValue>),
    Object(HashMap<String, JsonValue>),
}

impl JsonValue {
    fn get(&self, key: &str) -> Option<&JsonValue> {
        match self {
            Self::Object(map) => map.get(key),
            _ => None,
        }
    }
    fn get_str(&self, key: &str) -> Option<&str> {
        match self.get(key) {
            Some(Self::String(s)) => Some(s.as_str()),
            _ => None,
        }
    }
    fn get_u64(&self, key: &str) -> Option<u64> {
        match self.get(key) {
            Some(Self::Number(n)) if *n >= 0.0 && n.is_finite() => Some(*n as u64),
            _ => None,
        }
    }
    fn get_bool(&self, key: &str) -> Option<bool> {
        match self.get(key) {
            Some(Self::Bool(b)) => Some(*b),
            _ => None,
        }
    }
    fn get_array(&self, key: &str) -> Option<&[JsonValue]> {
        match self.get(key) {
            Some(Self::Array(arr)) => Some(arr.as_slice()),
            _ => None,
        }
    }
}

fn parse_json_body(body: &[u8]) -> std::result::Result<JsonValue, String> {
    let text = std::str::from_utf8(body).map_err(|_| "invalid UTF-8 JSON body".to_string())?;
    let mut parser = JsonParser {
        chars: text.as_bytes(),
        pos: 0,
    };
    let val = parser.parse_value(0)?;
    parser.skip_ws();
    if parser.pos != parser.chars.len() {
        return Err("unexpected trailing characters in JSON".to_string());
    }
    Ok(val)
}

struct JsonParser<'a> {
    chars: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn skip_ws(&mut self) {
        while self.pos < self.chars.len()
            && matches!(self.chars[self.pos], b' ' | b'\t' | b'\r' | b'\n')
        {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.chars.get(self.pos).copied()
    }

    fn parse_value(&mut self, depth: usize) -> std::result::Result<JsonValue, String> {
        if depth > 32 {
            return Err("JSON nesting too deep".to_string());
        }
        self.skip_ws();
        match self.peek() {
            Some(b'"') => self.parse_string().map(JsonValue::String),
            Some(b'{') => self.parse_object(depth + 1),
            Some(b'[') => self.parse_array(depth + 1),
            Some(b't') => self.expect_literal(b"true", JsonValue::Bool(true)),
            Some(b'f') => self.expect_literal(b"false", JsonValue::Bool(false)),
            Some(b'n') => self.expect_literal(b"null", JsonValue::Null),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            _ => Err("invalid JSON value".to_string()),
        }
    }

    fn expect_literal(
        &mut self,
        lit: &[u8],
        val: JsonValue,
    ) -> std::result::Result<JsonValue, String> {
        if self.chars[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(val)
        } else {
            Err("invalid JSON literal".to_string())
        }
    }

    fn parse_object(&mut self, depth: usize) -> std::result::Result<JsonValue, String> {
        self.pos += 1; // '{'
        let mut map = HashMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err("expected JSON object key string".to_string());
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err("expected ':' in JSON object".to_string());
            }
            self.pos += 1;
            let val = self.parse_value(depth)?;
            map.insert(key, val);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(JsonValue::Object(map));
                }
                _ => return Err("expected ',' or '}' in JSON object".to_string()),
            }
        }
    }

    fn parse_array(&mut self, depth: usize) -> std::result::Result<JsonValue, String> {
        self.pos += 1; // '['
        let mut arr = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(arr));
        }
        loop {
            let val = self.parse_value(depth)?;
            arr.push(val);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JsonValue::Array(arr));
                }
                _ => return Err("expected ',' or ']' in JSON array".to_string()),
            }
        }
    }

    fn parse_string(&mut self) -> std::result::Result<String, String> {
        self.pos += 1; // '"'
        let mut bytes = Vec::new();
        while self.pos < self.chars.len() {
            let b = self.chars[self.pos];
            self.pos += 1;
            match b {
                b'"' => {
                    return String::from_utf8(bytes)
                        .map_err(|_| "invalid UTF-8 in JSON string".to_string());
                }
                b'\\' => {
                    let esc = *self
                        .chars
                        .get(self.pos)
                        .ok_or_else(|| "unterminated escape sequence".to_string())?;
                    self.pos += 1;
                    match esc {
                        b'"' => bytes.push(b'"'),
                        b'\\' => bytes.push(b'\\'),
                        b'/' => bytes.push(b'/'),
                        b'b' => bytes.push(0x08),
                        b'f' => bytes.push(0x0C),
                        b'n' => bytes.push(b'\n'),
                        b'r' => bytes.push(b'\r'),
                        b't' => bytes.push(b'\t'),
                        b'u' => {
                            let ch = self.parse_unicode_escape()?;
                            let mut tmp = [0u8; 4];
                            bytes.extend_from_slice(ch.encode_utf8(&mut tmp).as_bytes());
                        }
                        _ => return Err("invalid JSON escape character".to_string()),
                    }
                }
                other => bytes.push(other),
            }
        }
        Err("unterminated JSON string".to_string())
    }

    fn parse_unicode_escape(&mut self) -> std::result::Result<char, String> {
        let code = self.read_hex4()?;
        if (0xD800..=0xDBFF).contains(&code) {
            if self.chars.get(self.pos..self.pos + 2) != Some(b"\\u") {
                return Err("missing low surrogate in JSON escape".to_string());
            }
            self.pos += 2;
            let low = self.read_hex4()?;
            if !(0xDC00..=0xDFFF).contains(&low) {
                return Err("invalid low surrogate in JSON escape".to_string());
            }
            let combined = 0x10000 + (((u32::from(code - 0xD800)) << 10) | u32::from(low - 0xDC00));
            char::from_u32(combined).ok_or_else(|| "invalid unicode scalar".to_string())
        } else {
            char::from_u32(u32::from(code)).ok_or_else(|| "invalid unicode escape".to_string())
        }
    }

    fn read_hex4(&mut self) -> std::result::Result<u16, String> {
        if self.pos + 4 > self.chars.len() {
            return Err("truncated \\uXXXX escape".to_string());
        }
        let mut val = 0u16;
        for _ in 0..4 {
            let d = hex_val(self.chars[self.pos])
                .ok_or_else(|| "invalid hex digit in \\uXXXX".to_string())?;
            val = (val << 4) | u16::from(d);
            self.pos += 1;
        }
        Ok(val)
    }

    fn parse_number(&mut self) -> std::result::Result<JsonValue, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        while self
            .peek()
            .is_some_and(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-'))
        {
            if (self.chars[self.pos] == b'-' || self.chars[self.pos] == b'+')
                && !matches!(self.chars[self.pos - 1], b'e' | b'E')
            {
                break;
            }
            self.pos += 1;
        }
        let s = std::str::from_utf8(&self.chars[start..self.pos])
            .map_err(|_| "invalid JSON number".to_string())?;
        let n = s
            .parse::<f64>()
            .map_err(|_| format!("invalid JSON number '{s}'"))?;
        Ok(JsonValue::Number(n))
    }
}

/// Convenience helper for opening `dir` and starting the Web Studio server.
pub fn serve_dir(dir: &Path, config: &ServerConfig) -> Result<()> {
    let engine = Engine::open_default(dir)?;
    serve(engine, config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_decode_handles_utf8_and_plus() {
        assert_eq!(percent_decode("user%3A1+test"), "user:1 test");
        assert_eq!(
            percent_decode("%D0%BF%D1%80%D0%B8%D0%B2%D0%B5%D1%82"),
            "привет"
        );
    }

    #[test]
    fn json_parser_handles_nested_and_unicode() {
        let raw =
            br#"{"key":"a\"b","value":"hello \u043c\u0438\u0440","ops":[{"op":"put","key":"k"}]}"#;
        let parsed = parse_json_body(raw).unwrap();
        assert_eq!(parsed.get_str("key"), Some("a\"b"));
        assert_eq!(parsed.get_str("value"), Some("hello мир"));
        assert_eq!(parsed.get_array("ops").unwrap().len(), 1);
    }

    #[test]
    fn api_routes_crud_and_snapshots_roundtrip() {
        let dir = std::env::temp_dir().join(format!("kvforge-srv-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let engine = Engine::open_default(&dir).unwrap();
        let state = AppState {
            engine,
            snapshots: Mutex::new(SnapshotRegistry {
                next_id: 1,
                items: HashMap::new(),
            }),
            last_verify: Mutex::new(None),
            version: "test",
        };

        let put_req = HttpRequest {
            method: "POST".into(),
            path: "/api/kv".into(),
            query: HashMap::new(),
            body: br#"{"key":"u:1","value":"alice"}"#.to_vec(),
        };
        assert_eq!(route(&put_req, &state).status, 200);

        let snap_req = HttpRequest {
            method: "POST".into(),
            path: "/api/snapshots".into(),
            query: HashMap::new(),
            body: br#"{"label":"s1"}"#.to_vec(),
        };
        assert_eq!(route(&snap_req, &state).status, 201);

        let upd_req = HttpRequest {
            method: "POST".into(),
            path: "/api/kv".into(),
            query: HashMap::new(),
            body: br#"{"key":"u:1","value":"alice-v2"}"#.to_vec(),
        };
        assert_eq!(route(&upd_req, &state).status, 200);

        let mut q = HashMap::new();
        q.insert("snapshot".into(), "1".into());
        let list_snap = HttpRequest {
            method: "GET".into(),
            path: "/api/keys".into(),
            query: q,
            body: Vec::new(),
        };
        let body = String::from_utf8(route(&list_snap, &state).body).unwrap();
        assert!(body.contains(r#""value":"alice""#));

        let exec_req = HttpRequest {
            method: "POST".into(),
            path: "/api/exec".into(),
            query: HashMap::new(),
            body: br#"{"command":"GET u:1"}"#.to_vec(),
        };
        let exec_body = String::from_utf8(route(&exec_req, &state).body).unwrap();
        assert!(exec_body.contains("alice-v2"));

        let del_snap = HttpRequest {
            method: "DELETE".into(),
            path: "/api/snapshots/1".into(),
            query: HashMap::new(),
            body: Vec::new(),
        };
        assert_eq!(route(&del_snap, &state).status, 200);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn http_request_parser_reads_query_and_body() {
        let raw = b"POST /api/kv?foo=bar%3A1 HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 13\r\n\r\n{\"a\":\"hello\"}";
        let mut reader = BufReader::new(&raw[..]);
        let req = read_request(&mut reader).ok().flatten().unwrap();
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/api/kv");
        assert_eq!(req.query.get("foo").map(String::as_str), Some("bar:1"));
        assert_eq!(req.body, br#"{"a":"hello"}"#);
    }
}
