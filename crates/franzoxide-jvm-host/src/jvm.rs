//! The embedded JVM and the one call the host makes into it:
//! `io.franzoxide.jvm.Bridge.call(op, handle, json)`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use franzoxide_plugin_sdk::{ConnectError, ConnectResult, ConnectorContext};
use jni::objects::{JClass, JString, JValue};
use jni::refs::Global;
use jni::sys::{JNIEnv, jclass, jlong};
use jni::{InitArgsBuilder, JNIVersion, JavaVM, NativeMethod, jni_sig, jni_str};
use serde_json::{Value as Json, json};

const BRIDGE_JAR: &str = "franzoxide-jvm-bridge.jar";

/// Connector contexts, by handle, for `requestTaskReconfiguration()`.
static CONTEXTS: LazyLock<Mutex<HashMap<i64, ConnectorContext>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Native side of `Bridge.requestReconfiguration(long)`.
extern "system" fn request_reconfiguration(_env: *mut JNIEnv, _class: jclass, handle: jlong) {
    if let Some(ctx) = CONTEXTS.lock().expect("contexts").get(&handle) {
        ctx.request_task_reconfiguration();
    }
}

pub(crate) fn register_context(handle: i64, ctx: ConnectorContext) {
    CONTEXTS.lock().expect("contexts").insert(handle, ctx);
}

pub(crate) fn unregister_context(handle: i64) {
    CONTEXTS.lock().expect("contexts").remove(&handle);
}

/// Where the bridge jar and its libraries are, and how to start the JVM.
#[derive(Debug, Clone, Default)]
pub struct JvmOptions {
    /// Directory holding `franzoxide-jvm-bridge.jar` and `lib/*.jar`.
    pub home: PathBuf,
    /// Extra JVM options (`-Xmx1g`, `-Dkey=value`...).
    pub options: Vec<String>,
}

impl JvmOptions {
    /// The class path: the bridge jar and every jar of `lib/`.
    fn class_path(&self) -> ConnectResult<String> {
        let bridge = self.home.join(BRIDGE_JAR);
        if !bridge.is_file() {
            return Err(ConnectError::new(format!(
                "{} not found (set FRANZOXIDE_JVM_HOME to the directory holding it)",
                bridge.display()
            )));
        }
        let mut jars = vec![bridge];
        let lib = self.home.join("lib");
        if lib.is_dir() {
            let mut libs: Vec<PathBuf> = std::fs::read_dir(&lib)?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|e| e == "jar"))
                .collect();
            libs.sort();
            jars.extend(libs);
        }
        let parts: Vec<String> = jars.iter().map(|p| p.display().to_string()).collect();
        Ok(parts.join(":"))
    }
}

/// The JVM of this process, with the bridge loaded.
#[derive(Clone)]
pub struct Jvm {
    vm: JavaVM,
    bridge: Arc<Global<JClass<'static>>>,
}

impl std::fmt::Debug for Jvm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Jvm")
    }
}

fn jni_error(e: jni::errors::Error) -> ConnectError {
    match e {
        jni::errors::Error::CaughtJavaException {
            name, msg, stack, ..
        } => ConnectError {
            message: msg,
            error_class: name,
            stack_trace: stack,
            ..Default::default()
        },
        other => ConnectError::new(format!("JNI call failed: {other}")),
    }
}

impl Jvm {
    /// Starts the JVM (once per process) and loads the bridge.
    pub fn start(options: &JvmOptions) -> ConnectResult<Self> {
        let mut args = InitArgsBuilder::new()
            .version(JNIVersion::V1_8)
            .option(format!("-Djava.class.path={}", options.class_path()?))
            // Leave SIGINT/SIGTERM and friends to the Rust process.
            .option("-Xrs");
        for o in &options.options {
            args = args.option(o.clone());
        }
        let args = args
            .build()
            .map_err(|e| ConnectError::new(format!("invalid JVM options: {e}")))?;
        let vm = JavaVM::new(args)
            .map_err(|e| ConnectError::new(format!("cannot start the JVM: {e}")))?;
        let bridge = vm
            .attach_current_thread(|env| -> jni::errors::Result<_> {
                let class = env.find_class(jni_str!("io/franzoxide/jvm/Bridge"))?;
                let methods = [unsafe {
                    NativeMethod::from_raw_parts(
                        jni_str!("requestReconfiguration"),
                        jni_str!("(J)V"),
                        request_reconfiguration as *mut std::ffi::c_void,
                    )
                }];
                unsafe { env.register_native_methods(&class, &methods)? };
                env.new_global_ref(class)
            })
            .map_err(jni_error)?;
        Ok(Jvm {
            vm,
            bridge: Arc::new(bridge),
        })
    }

    /// `Bridge.call`, blocking: the result, and the sink task actions.
    pub fn call(&self, op: &str, handle: i64, request: &Json) -> ConnectResult<Response> {
        let request = request.to_string();
        let raw = self
            .vm
            .attach_current_thread(|env| -> jni::errors::Result<String> {
                let op = env.new_string(op)?;
                let req = env.new_string(&request)?;
                let out = env
                    .call_static_method(
                        self.bridge.as_ref(),
                        jni_str!("call"),
                        jni_sig!("(Ljava/lang/String;JLjava/lang/String;)Ljava/lang/String;"),
                        &[
                            JValue::Object(&op),
                            JValue::Long(handle),
                            JValue::Object(&req),
                        ],
                    )?
                    .l()?;
                let out = env.cast_local::<JString>(out)?;
                out.try_to_string(env)
            })
            .map_err(jni_error)?;
        let mut response: Json = serde_json::from_str(&raw)
            .map_err(|e| ConnectError::new(format!("invalid bridge response: {e}")))?;
        if let Some(error) = response.get("error") {
            return Err(error_from_json(error));
        }
        Ok(Response {
            result: response.get_mut("ok").map(Json::take).unwrap_or(Json::Null),
            actions: response.get_mut("actions").map(Json::take),
        })
    }

    /// [`Jvm::call`] on a blocking thread.
    pub async fn call_async(
        &self,
        op: &str,
        handle: i64,
        request: Json,
    ) -> ConnectResult<Response> {
        let jvm = self.clone();
        let op = op.to_owned();
        tokio::task::spawn_blocking(move || jvm.call(&op, handle, &request))
            .await
            .map_err(|e| ConnectError::new(format!("JVM call interrupted: {e}")))?
    }

    /// Scans `plugin.path` and describes the connectors found.
    pub fn init(&self, plugin_path: &[String]) -> ConnectResult<Json> {
        Ok(self
            .call("init", 0, &json!({ "pluginPath": plugin_path }))?
            .result)
    }

    /// Releases a connector or task instance.
    pub async fn release(&self, handle: i64) {
        if let Err(e) = self.call_async("release", handle, Json::Null).await {
            tracing::warn!(handle, "cannot release a JVM instance: {}", e.message);
        }
    }
}

/// What a bridge call answered.
#[derive(Debug, Default)]
pub struct Response {
    pub result: Json,
    /// Sink task context actions, if any were requested.
    pub actions: Option<Json>,
}

fn error_from_json(e: &Json) -> ConnectError {
    let text = |k: &str| {
        e.get(k)
            .and_then(Json::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    ConnectError {
        message: text("message"),
        error_class: text("class"),
        stack_trace: text("stack"),
        retriable: e.get("retriable").and_then(Json::as_bool).unwrap_or(false),
        retry_after_ms: None,
    }
}

/// The default bridge location: `FRANZOXIDE_JVM_HOME`, else
/// `../share/franzoxide/jvm` next to the binary.
pub fn default_home() -> PathBuf {
    if let Some(home) = std::env::var_os("FRANZOXIDE_JVM_HOME") {
        return PathBuf::from(home);
    }
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf))
        .map(|bin| bin.join("../share/franzoxide/jvm"))
        .unwrap_or_else(|| PathBuf::from("/usr/local/share/franzoxide/jvm"))
}
