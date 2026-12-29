//! SolidCraft open in a browser tab, driven as the desktop app is: the tab links to a
//! [`TabLink`], a control server in this process passes requests on to it, and [`Remote`] talks
//! to that server. What a request writes stays in the tab's memory, so the files it named are
//! fetched from there and written here, in the request's folders.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::channel;
use std::time::Duration;

use craft_tab_link::TabLink;
use serde_json::{Value, json};
use solidcraft_control::server::{Hub, LONG_WAIT, Protocol, Summary, new_token};
use solidcraft_control::{ControlRequest, NOT_RUN};
use solidcraft_engine::control_pending;
use solidcraft_engine::doc::canvas::base64_decode;
use solidcraft_engine::io::vfs::{self, PathScope};

use super::Remote;
use super::remote::is_read_only_query;

/// The tab's own method for a file in its memory: `{path}` gives its bytes as base64 and lets go
/// of them, or null when there is none.
const TAKE_FILE: &str = "tab.take_file";

/// How long the tab may take to hand over a file.
const FILE_WAIT: Duration = Duration::from_secs(60);

/// What the tab's requests mean to the control server.
struct Tab;

impl Protocol for Tab {
    fn summary(&self, method: &str, params: &Value) -> Summary {
        Summary {
            what: control_pending::describe(method, params),
            effect: control_pending::effect(method, params),
            command: None,
            steps: params.get("commands").and_then(Value::as_array).map(Vec::len),
            long: method == "engine.batch",
        }
    }

    fn document(&self) -> &'static str {
        "design"
    }

    fn change_event(&self) -> &'static str {
        "design.changed"
    }

    fn revision_method(&self) -> &'static str {
        "document.revision"
    }

    fn docs(&self) -> &'static str {
        "docs/control-protocol.md"
    }

    fn is_read_only(&self, method: &str, params: &Value) -> bool {
        is_read_only_query(method, params)
    }

    fn capabilities(&self) -> Value {
        json!({
            "version": env!("CARGO_PKG_VERSION"),
            "param_check": solidcraft_engine::schema::ParamCheck::ALL.map(|l| l.name()),
            "screenshot_labels": ["bodies"],
            "screenshot_shown": solidcraft_engine::view::PICTURE_SHOWN_KEYS,
            "screenshot_threads": true,
            "screenshot_transparent": true,
            "joint_pose": true,
        })
    }
}

impl Remote {
    /// The app in whichever browser tab is linked to `port` when a call is made: a tab of a page of
    /// `origins` that holds the token in `token_file`, which is made when missing.
    pub fn in_tab(port: u16, token_file: &Path, origins: Vec<String>) -> std::io::Result<Self> {
        let link = Arc::new(TabLink::on_port(port, token_file, origins)?);
        let token = new_token().ok_or_else(|| std::io::Error::other("no random token available"))?;
        let listener = TcpListener::bind(("127.0.0.1", 0))?;
        let addr = listener.local_addr()?.to_string();
        let (sender, requests) = channel::<ControlRequest>();
        Arc::new(Hub::new(Tab, || {}, solidcraft_engine::MAX_LINE)).listen(listener, token.clone(), sender, false)?;
        std::thread::Builder::new().name("mcp-tab".into()).spawn(move || {
            for request in requests {
                let link = Arc::clone(&link);
                // One the system has no thread for is dropped, which its connection reports.
                let _ = std::thread::Builder::new().name("mcp-tab request".into()).spawn(move || {
                    let reply = answer(&link, &request).unwrap_or_else(|error| json!({"ok": false, "error": error}));
                    let _ = request.reply.send(reply);
                });
            }
        })?;
        Ok(Self::new(&addr, Some(&token)))
    }
}

fn answer(link: &TabLink, request: &ControlRequest) -> Result<Value, String> {
    if !request.ticket.take() {
        return Err(format!("{NOT_RUN} it was cancelled"));
    }
    request.started.store(true, Ordering::Relaxed);
    if request.method == "control.subscribe" {
        // The tab has no way to say that its design changed: a client asks for the revision.
        return Err("unknown method `control.subscribe`".into());
    }
    let mut params = request.params.clone();
    let mut scope = None;
    if let Some(params) = params.as_object_mut() {
        // Folders of this computer. The tab's files are its own.
        let folders = params.remove("allow_paths");
        scope = folders.as_ref().and_then(Value::as_array).map(|f| PathScope::new(f.iter().filter_map(Value::as_str).map(PathBuf::from)));
        params.remove("design_folders");
        params.remove("allow_open_design");
    }
    let mut paths = Vec::new();
    named_files(&params, &mut paths);
    let reply = link.reply(&request.method, params, LONG_WAIT)?;
    if reply.get("ok").and_then(Value::as_bool) == Some(true) {
        for path in paths {
            let file = link.call(TAKE_FILE, json!({"path": path}), FILE_WAIT).map_err(|e| not_copied(&path, &e))?;
            if let Some(bytes) = file.as_str().and_then(base64_decode) {
                vfs::scoped(scope.clone(), || vfs::write(&path, &bytes)).map_err(|e| not_copied(&path, &e))?;
            }
        }
    }
    Ok(reply)
}

fn not_copied(path: &str, why: &dyn std::fmt::Display) -> String {
    format!("it ran in the browser tab, but `{path}` was not copied from there: {why}")
}

/// The files a request names, its steps' included.
fn named_files(params: &Value, paths: &mut Vec<String>) {
    match params {
        Value::Object(fields) => {
            for (key, value) in fields {
                match value {
                    Value::String(path) if key == "path" || key == "overlay" => paths.push(path.clone()),
                    _ => named_files(value, paths),
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| named_files(item, paths)),
        _ => {}
    }
}
