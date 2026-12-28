// Copyright 2026 Oleg Tsarev
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Starts, changes and stops the export. While it is off there is no task,
//! `/dev/kmsg` is not open and the queue holds nothing.

use super::encode::{self, Resource};
use super::exporter::{backoff, Failure, Sender, TIMEOUT};
use super::kmsg;
use super::layer::quietly;
use super::queue::{self, monotonic_ns, wall_offset_ns, Queue, Record, Source, Value};
use super::settings::{self, load, origin, parse_ca, parse_endpoint, save, Config, Headers, Paths};
use crate::app::acme::service::Refusal;
use bytes::Bytes;
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// How long the last send may take when the daemon stops.
const LAST_FLUSH: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// The longest that a record waits for a batch to fill.
    pub flush: Duration,
    pub backoff_first: Duration,
    pub backoff_max: Duration,
    pub request: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            flush: Duration::from_secs(5),
            backoff_first: Duration::from_secs(5),
            backoff_max: Duration::from_secs(300),
            request: TIMEOUT,
        }
    }
}

/// What a PUT asks for. A field that is absent keeps what is stored. No
/// `Debug`: the header values are secrets.
pub struct Change {
    pub enabled: bool,
    pub endpoint: Option<String>,
    pub ca_certificate: Option<Option<String>>,
    pub headers: Option<BTreeMap<String, String>>,
    pub include_kernel: Option<bool>,
}

/// `GET /api/bmc/otlp`. No header value is a field of this.
#[derive(Debug, Serialize)]
pub struct View {
    pub enabled: bool,
    pub endpoint: Option<String>,
    pub ca_certificate: Option<String>,
    pub header_names: Vec<String>,
    pub include_kernel: bool,
    pub status: Status,
}

/// Counted since the daemon started.
#[derive(Debug, Serialize)]
pub struct Status {
    pub queued: usize,
    pub sent: u64,
    pub dropped: u64,
    pub last_success: Option<String>,
    pub last_error: Option<String>,
}

/// `POST /api/bmc/otlp/test`.
#[derive(Debug, Serialize)]
pub struct TestOutcome {
    pub ok: bool,
    pub status: Option<u16>,
    pub error: Option<&'static str>,
}

#[derive(Default)]
struct Counters {
    sent: u64,
    last_success: Option<i64>,
    last_error: Option<&'static str>,
}

/// What the tasks share with the service.
struct Shared {
    queue: Arc<Queue>,
    counters: Mutex<Counters>,
    /// One request at a time.
    sending: tokio::sync::Mutex<()>,
    kernel_next: AtomicU64,
    timing: Timing,
}

impl Shared {
    fn counters(&self) -> MutexGuard<'_, Counters> {
        self.counters.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn succeeded(&self, records: usize) {
        let mut counters = self.counters();
        counters.sent += records as u64;
        counters.last_success = Some(chrono::Utc::now().timestamp());
        counters.last_error = None;
    }
}

struct Running {
    stop: watch::Sender<bool>,
    exporter: JoinHandle<()>,
    kernel: Option<JoinHandle<()>>,
    sender: Arc<Sender>,
}

impl Running {
    /// Tells both tasks to end. A batch being sent goes back to the queue.
    fn stop(self) -> JoinHandle<()> {
        let _ = self.stop.send(true);
        if let Some(kernel) = self.kernel {
            kernel.abort();
        }
        self.exporter
    }
}

#[derive(Default)]
struct State {
    config: Config,
    /// Why the stored settings are not in use.
    broken: Option<&'static str>,
    running: Option<Running>,
}

pub struct OtlpService {
    paths: Paths,
    kmsg: PathBuf,
    /// The daemon's main runtime. A request handler runs on a worker's, which
    /// is not where a task that outlives it belongs.
    runtime: Handle,
    shared: Arc<Shared>,
    state: Mutex<State>,
}

/// The name and version of what the records of `source` come from.
fn resource(source: Source, os_version: Option<&str>) -> Resource {
    let read = |path: &str| {
        std::fs::read_to_string(path)
            .map(|s| s.trim_end_matches(['\0', '\n']).to_string())
            .ok()
    };
    let (name, version, scope) = match source {
        Source::Daemon => ("bmcd", Some(env!("CARGO_PKG_VERSION").to_string()), "bmcd"),
        Source::Kernel => ("kernel", read("/proc/sys/kernel/osrelease"), "kmsg"),
    };
    let mut attributes = vec![("service.name", name.to_string())];
    // Read at each send: the board can be renamed.
    if let Some(host) = read("/proc/sys/kernel/hostname") {
        attributes.push(("host.name", host));
    }
    if let Some(version) = version {
        attributes.push(("service.version", version));
    }
    if let Some(os) = os_version {
        attributes.push(("os.version", os.to_string()));
    }
    Resource { attributes, scope }
}

fn body(records: &[Record], os_version: Option<&str>) -> Bytes {
    encode::request(records, wall_offset_ns(), |source| {
        resource(source, os_version)
    })
    .into()
}

/// Sends batches until told to stop. A change of state is logged, once.
async fn export(shared: Arc<Shared>, sender: Arc<Sender>, mut stop: watch::Receiver<bool>) {
    let os_version = crate::app::bmc_info::firmware_version().await;
    let queue = shared.queue.clone();
    let timing = shared.timing;
    let mut failures = 0;
    let mut wait = Some(timing.flush);
    loop {
        if let Some(wait) = wait {
            // While backing off, a full batch does not cut the wait short.
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = queue.batch_ready.notified(), if failures == 0 => {}
                _ = stop.changed() => return,
            }
        }
        let (batch, more) = queue.take_batch();
        if batch.is_empty() {
            wait = Some(timing.flush);
            continue;
        }
        let body = body(&batch, os_version.as_deref());
        let sent = tokio::select! {
            sent = async {
                let _one = shared.sending.lock().await;
                sender.post(body).await
            } => sent,
            _ = stop.changed() => {
                queue.requeue(batch);
                return;
            }
        };
        match sent {
            Ok(_) => {
                if failures > 0 {
                    tracing::info!("log export works again");
                }
                failures = 0;
                shared.succeeded(batch.len());
                queue.report_drops();
                wait = (!more).then_some(timing.flush);
            }
            Err(failure) => {
                if failures == 0 {
                    tracing::warn!("log export fails: {}", failure.text);
                }
                failures += 1;
                shared.counters().last_error = Some(failure.text);
                if failure.retry {
                    queue.requeue(batch);
                } else {
                    queue.refused(&batch);
                }
                wait = Some(backoff(
                    timing.backoff_first,
                    timing.backoff_max,
                    failures,
                    failure.retry_after,
                ));
            }
        }
    }
}

/// Sends what is queued, for as long as it goes well.
async fn flush(shared: &Shared, sender: &Sender) {
    let os_version = crate::app::bmc_info::firmware_version().await;
    loop {
        let (batch, _) = shared.queue.take_batch();
        if batch.is_empty() {
            return;
        }
        let _one = shared.sending.lock().await;
        if sender
            .post(body(&batch, os_version.as_deref()))
            .await
            .is_err()
        {
            return;
        }
        shared.succeeded(batch.len());
    }
}

impl OtlpService {
    /// The service of the board, feeding from the daemon's logger.
    pub fn system() -> Self {
        Self::new(
            Paths::default(),
            "/dev/kmsg".into(),
            queue::global(),
            Timing::default(),
        )
    }

    /// Reads the settings and, when they say so, starts. Called on the runtime
    /// that the tasks are to run on. Never fails: bad settings mean off.
    pub fn new(paths: Paths, kmsg: PathBuf, queue: Arc<Queue>, timing: Timing) -> Self {
        let mut state = State::default();
        match load(&paths) {
            Ok(config) => state.config = config.unwrap_or_default(),
            Err(e) => {
                tracing::warn!("log export stays off: {e}");
                state.broken = Some("the stored settings cannot be read");
            }
        }
        let service = OtlpService {
            paths,
            kmsg,
            runtime: Handle::current(),
            shared: Arc::new(Shared {
                queue,
                counters: Mutex::default(),
                sending: tokio::sync::Mutex::default(),
                kernel_next: AtomicU64::new(0),
                timing,
            }),
            state: Mutex::new(state),
        };
        service.apply(&mut service.state());
        service
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Makes what runs match `state.config`.
    fn apply(&self, state: &mut State) {
        if let Some(running) = state.running.take() {
            running.stop();
        }
        let sender = if state.config.settings.enabled {
            Sender::new(&state.config, self.shared.timing.request)
                .map_err(|e| {
                    tracing::warn!("log export stays off: {e}");
                    state.broken = Some(e);
                })
                .ok()
        } else {
            None
        };
        let Some(sender) = sender.map(Arc::new) else {
            self.shared.queue.disable();
            return;
        };
        self.shared.queue.enable();
        let (stop, stopped) = watch::channel(false);
        let exporter = self.runtime.spawn(quietly(export(
            self.shared.clone(),
            sender.clone(),
            stopped,
        )));
        let kernel = state.config.settings.include_kernel.then(|| {
            let shared = self.shared.clone();
            let path = self.kmsg.clone();
            self.runtime.spawn(async move {
                let ended = match kmsg::open(&path) {
                    Ok(file) => kmsg::read(file, &shared.queue, &shared.kernel_next).await,
                    Err(e) => Err(e),
                };
                if let Err(e) = ended {
                    tracing::warn!("kernel messages are not exported: {e}");
                }
            })
        });
        state.running = Some(Running {
            stop,
            exporter,
            kernel,
            sender,
        });
    }

    pub fn view(&self) -> View {
        let state = self.state();
        let settings = &state.config.settings;
        let counters = self.shared.counters();
        View {
            enabled: state.running.is_some(),
            endpoint: Some(settings.endpoint.clone()).filter(|e| !e.is_empty()),
            ca_certificate: settings.ca_certificate.clone(),
            header_names: state.config.headers.names(),
            include_kernel: settings.include_kernel,
            status: Status {
                queued: self.shared.queue.len(),
                sent: counters.sent,
                dropped: self.shared.queue.dropped(),
                last_success: counters
                    .last_success
                    .and_then(|s| chrono::DateTime::from_timestamp(s, 0))
                    .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
                last_error: state.broken.or(counters.last_error).map(str::to_string),
            },
        }
    }

    /// The host of the stored endpoint, for an audit line.
    pub fn endpoint_host(&self) -> Option<String> {
        let endpoint = self.state().config.settings.endpoint.clone();
        parse_endpoint(&endpoint)
            .ok()?
            .host_str()
            .map(str::to_string)
    }

    /// Checks and stores the settings, then applies them.
    pub fn configure(&self, change: Change) -> Result<(), Refusal> {
        let mut state = self.state();
        let old = &state.config;
        let mut settings: settings::Settings = old.settings.clone();
        settings.enabled = change.enabled;
        if let Some(endpoint) = change.endpoint {
            settings.endpoint = if endpoint.is_empty() {
                endpoint
            } else {
                parse_endpoint(&endpoint)
                    .map_err(Refusal::Invalid)?
                    .to_string()
            };
        }
        if let Some(ca) = change.ca_certificate {
            if let Some(pem) = &ca {
                parse_ca(pem).map_err(Refusal::Invalid)?;
            }
            settings.ca_certificate = ca;
        }
        if let Some(include_kernel) = change.include_kernel {
            settings.include_kernel = include_kernel;
        }
        if settings.enabled && settings.endpoint.is_empty() {
            return Err(Refusal::Invalid(
                "give the `endpoint` to send log records to".to_string(),
            ));
        }
        let server = |url: &str| parse_endpoint(url).ok().map(|u| origin(&u));
        let same_server = server(&old.settings.endpoint) == server(&settings.endpoint);
        let headers = match change.headers {
            Some(given) => Headers::parse(given).map_err(Refusal::Invalid)?,
            // A stored secret is never sent to a server it was not given for.
            None if same_server => old.headers.clone(),
            None => Headers::default(),
        };
        if !headers.is_empty() && settings.endpoint.is_empty() {
            return Err(Refusal::Invalid(
                "headers need the `endpoint` they are for".to_string(),
            ));
        }
        let config = Config { settings, headers };
        // Refused now rather than found when the daemon next starts.
        if config.settings.enabled {
            Sender::new(&config, self.shared.timing.request)
                .map_err(|e| Refusal::Invalid(e.to_string()))?;
        }
        save(&self.paths, &config).map_err(Refusal::Failed)?;
        state.config = config;
        state.broken = None;
        self.shared.counters().last_error = None;
        self.apply(&mut state);
        Ok(())
    }

    /// Sends one record now, past the queue, with the stored settings.
    pub async fn test(&self) -> Result<TestOutcome, Refusal> {
        let config = self.state().config.clone();
        if config.settings.endpoint.is_empty() {
            return Err(Refusal::Conflict("no endpoint is set".to_string()));
        }
        let sender = Sender::new(&config, self.shared.timing.request)
            .map_err(|e| Refusal::Conflict(e.to_string()))?;
        let record = Record {
            source: Source::Daemon,
            monotonic_ns: monotonic_ns(),
            severity: 9,
            severity_text: "INFO",
            body: "test record from bmcd".to_string(),
            attributes: vec![("otlp.test".into(), Value::Bool(true))],
            drop_report: 0,
        };
        let os_version = crate::app::bmc_info::firmware_version().await;
        let body = body(&[record], os_version.as_deref());
        let sent = quietly(async {
            let _one = self.shared.sending.lock().await;
            sender.post(body).await
        })
        .await;
        Ok(match sent {
            Ok(status) => TestOutcome {
                ok: true,
                status: Some(status),
                error: None,
            },
            Err(Failure { status, text, .. }) => TestOutcome {
                ok: false,
                status,
                error: Some(text),
            },
        })
    }

    /// Stops, after one last send of what is queued.
    pub async fn shutdown(&self) {
        let running = self.state().running.take();
        let Some(running) = running else {
            return;
        };
        let sender = running.sender.clone();
        let exporter = running.stop();
        let _ = tokio::time::timeout(
            LAST_FLUSH,
            quietly(async {
                // Its batch is back in the queue once it has ended.
                let _ = exporter.await;
                flush(&self.shared, &sender).await;
            }),
        )
        .await;
        self.shared.queue.disable();
    }

    #[cfg(test)]
    pub fn running(&self) -> (bool, bool) {
        let state = self.state();
        let running = state.running.as_ref();
        (
            running.is_some(),
            running.is_some_and(|r| r.kernel.is_some()),
        )
    }
}
