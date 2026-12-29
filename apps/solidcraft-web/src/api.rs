//! Promise-based access to the running app's existing control channel, and the page's link to an
//! MCP server (`solidcraft-cli mcp --tab`), which sends its requests down the same channel.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::mpsc::{Receiver, Sender, TryRecvError};
use std::time::Duration;

use craft_web_api::methods::Methods;
use craft_web_api::page::{self, PageApi};
use serde_json::{Value, json};
use solidcraft_control::ControlRequest;
use solidcraft_engine::doc::canvas::base64_encode;
use solidcraft_engine::io::{MAX_DESIGN_BYTES, vfs};
use wasm_bindgen::{JsValue, closure::Closure};

use crate::disk;

const MAX_PENDING: usize = 256;
const MAX_JSON_BYTES: usize = 16 * 1024 * 1024;
/// How long a linked server's request may take: the server says itself when one is still running.
const LINKED_TIMEOUT_MS: u32 = 3_600_000;

struct Pending {
    reply: Receiver<Value>,
    resolve: js_sys::Function,
    reject: js_sys::Function,
}

#[derive(Clone)]
pub struct Api {
    sender: Sender<ControlRequest>,
    pending: Rc<RefCell<Vec<Pending>>>,
    /// Requests of a linked server without a reply yet.
    linked: Rc<Cell<usize>>,
    ctx: egui::Context,
}

/// What a command wrote to `path` in the page's memory, as base64, let go of here; null when it
/// went elsewhere (the browser's storage, a download) or there is none.
fn take_file(params: &Value) -> Value {
    let path = params.get("path").and_then(Value::as_str).unwrap_or_default();
    if disk::route(path) != disk::WriteTo::Memory || path.starts_with(disk::UPLOAD_PREFIX) {
        return Value::Null;
    }
    let Ok(bytes) = vfs::read(path, MAX_DESIGN_BYTES) else { return Value::Null };
    let _ = vfs::remove(path);
    base64_encode(&bytes).into()
}

fn params(value: &JsValue) -> Result<Value, String> {
    if value.is_undefined() || value.is_null() {
        return Ok(json!({}));
    }
    let text = js_sys::JSON::stringify(value).ok().and_then(|v| v.as_string()).ok_or("params must be JSON serializable")?;
    if text.len() > MAX_JSON_BYTES {
        return Err("params exceed 16 MiB".into());
    }
    serde_json::from_str(&text).map_err(|e| format!("invalid params: {e}"))
}

fn error(message: &str) -> JsValue {
    js_sys::Error::new(message).into()
}

impl Api {
    pub fn install(sender: Sender<ControlRequest>, ctx: egui::Context) -> Result<Self, JsValue> {
        let api = Self { sender, pending: Rc::default(), linked: Rc::default(), ctx };
        let object = js_sys::Object::new();
        let request = api.clone();
        let execute = api.clone();
        let commands = api.clone();
        let inspect = api.clone();
        let buttons = api.ctx.clone();
        for (name, function) in [
            (
                "request",
                Closure::<dyn Fn(String, JsValue) -> js_sys::Promise>::new(move |method: String, value: JsValue| {
                    request.request(&method, params(&value))
                })
                .into_js_value(),
            ),
            (
                "execute",
                Closure::<dyn Fn(String, JsValue) -> js_sys::Promise>::new(move |command: String, value: JsValue| {
                    execute.request("engine.execute", params(&value).map(|p| json!({"command": command, "params": p})))
                })
                .into_js_value(),
            ),
            ("commands", Closure::<dyn Fn() -> js_sys::Promise>::new(move || commands.request("engine.commands", Ok(json!({})))).into_js_value()),
            (
                "inspect",
                Closure::<dyn Fn(JsValue) -> js_sys::Promise>::new(move |value: JsValue| inspect.request("document.inspect", params(&value)))
                    .into_js_value(),
            ),
            // The mouse buttons egui holds now, by bit as in a pointer event's `buttons`
            // (1 primary, 2 secondary, 4 middle, 8 back, 16 forward): for checking that they
            // follow the browser's (`mouse_buttons`).
            (
                "buttons",
                Closure::<dyn Fn() -> u32>::new(move || {
                    crate::mouse_buttons::egui_down(&buttons).iter().enumerate().filter(|(_, down)| **down).map(|(bit, _)| 1 << bit).sum()
                })
                .into_js_value(),
            ),
        ] {
            js_sys::Reflect::set(&object, &name.into(), &function)?;
        }
        let window = web_sys::window().ok_or_else(|| error("no window"))?;
        js_sys::Reflect::set(&window, &"solidcraft".into(), &object)?;
        // Adds `link`, `unlink` and `linked`; the functions above stay.
        let linked = api.clone();
        let methods = Methods { screenshot: Some("ui.screenshot"), ..Methods::NONE };
        let page = PageApi::new("solidcraft", methods, Rc::new(move |method, params| linked.linked_request(&method, params)));
        Rc::new(page.with_timeout(LINKED_TIMEOUT_MS)).install()?;
        Ok(api)
    }

    /// A linked server's request, answered with the control channel's whole reply.
    fn linked_request(&self, method: &str, params: Value) -> page::ReplyFuture {
        if method == "tab.take_file" {
            return Box::pin(std::future::ready(json!({"ok": true, "result": take_file(&params)})));
        }
        let (request, reply) = ControlRequest::new(method, params);
        // A request that can't be sent is dropped, which its reply says.
        let _ = self.sender.send(request);
        self.linked.set(self.linked.get() + 1);
        self.ctx.request_repaint();
        let linked = Rc::clone(&self.linked);
        Box::pin(async move {
            let reply = page::reply(reply).await;
            linked.set(linked.get() - 1);
            reply
        })
    }

    fn request(&self, method: &str, params: Result<Value, String>) -> js_sys::Promise {
        let params = match params {
            Ok(params) => params,
            Err(message) => return js_sys::Promise::reject(&error(&message)),
        };
        if self.pending.borrow().len() >= MAX_PENDING {
            return js_sys::Promise::reject(&error("too many pending SolidCraft requests (maximum 256)"));
        }
        js_sys::Promise::new(&mut |resolve, reject| {
            let (request, reply) = ControlRequest::new(method, params.clone());
            if self.sender.send(request).is_err() {
                let _ = reject.call1(&JsValue::UNDEFINED, &error("SolidCraft is not running"));
                return;
            }
            self.pending.borrow_mut().push(Pending { reply, resolve, reject });
            self.ctx.request_repaint();
        })
    }

    pub fn poll(&self) {
        let mut completed = Vec::new();
        self.pending.borrow_mut().retain_mut(|pending| {
            let result = match pending.reply.try_recv() {
                Ok(reply) => {
                    if reply.get("ok").and_then(Value::as_bool) == Some(true) {
                        js_sys::JSON::parse(&reply.get("result").unwrap_or(&Value::Null).to_string())
                    } else {
                        Err(error(reply.get("error").and_then(Value::as_str).unwrap_or("SolidCraft request failed")))
                    }
                }
                Err(TryRecvError::Empty) => return true,
                Err(TryRecvError::Disconnected) => Err(error("SolidCraft request dropped")),
            };
            completed.push((pending.resolve.clone(), pending.reject.clone(), result));
            false
        });
        // Release the queue before calling JavaScript, which can submit another request.
        for (resolve, reject, result) in completed {
            match result {
                Ok(value) => {
                    let _ = resolve.call1(&JsValue::UNDEFINED, &value);
                }
                Err(error) => {
                    let _ = reject.call1(&JsValue::UNDEFINED, &error);
                }
            }
        }
        if !self.pending.borrow().is_empty() || self.linked.get() > 0 {
            self.ctx.request_repaint_after(Duration::from_millis(16));
        }
    }
}
