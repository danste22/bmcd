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

//! The service against a collector on the loopback interface.

use super::encode::decode;
use super::queue::{record, Queue};
use super::service::{Change, OtlpService, Timing};
use super::settings::Paths;
use openssl::asn1::Asn1Time;
use openssl::pkey::PKey;
use openssl::ssl::{SslAcceptor, SslMethod};
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// One request that the collector got.
#[derive(Clone)]
pub struct Request {
    pub head: String,
    pub body: Vec<u8>,
}

/// Answers with the statuses it was given, then with 200. One connection per
/// request.
pub struct Collector {
    pub url: String,
    pub requests: Arc<Mutex<Vec<Request>>>,
    pub answers: Arc<Mutex<VecDeque<&'static str>>>,
}

fn serve<S: Read + Write>(
    mut stream: S,
    requests: &Mutex<Vec<Request>>,
    answers: &Mutex<VecDeque<&'static str>>,
) -> Option<()> {
    let mut read = Vec::new();
    let mut chunk = [0; 4096];
    let (head, length, start) = loop {
        let n = stream.read(&mut chunk).ok().filter(|&n| n > 0)?;
        read.extend_from_slice(&chunk[..n]);
        if let Some(end) = read.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&read[..end]).to_ascii_lowercase();
            let length: usize = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0);
            break (head, length, end + 4);
        }
    };
    while read.len() < start + length {
        let n = stream.read(&mut chunk).ok().filter(|&n| n > 0)?;
        read.extend_from_slice(&chunk[..n]);
    }
    requests.lock().expect("requests").push(Request {
        head,
        body: read.split_off(start),
    });
    let status = answers
        .lock()
        .expect("answers")
        .pop_front()
        .unwrap_or("200 OK");
    write!(
        stream,
        "HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    )
    .ok()?;
    stream.flush().ok()
}

impl Collector {
    pub fn start(answers: &[&'static str]) -> Self {
        Self::listen(answers, None)
    }

    fn listen(answers: &[&'static str], tls: Option<SslAcceptor>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
        let scheme = if tls.is_some() { "https" } else { "http" };
        let url = format!(
            "{scheme}://{}/v1/logs",
            listener.local_addr().expect("address")
        );
        let collector = Collector {
            url,
            requests: Arc::default(),
            answers: Arc::new(Mutex::new(answers.iter().copied().collect())),
        };
        let (requests, answers) = (collector.requests.clone(), collector.answers.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream): Result<TcpStream, _> = stream else {
                    continue;
                };
                match &tls {
                    Some(tls) => {
                        if let Ok(stream) = tls.accept(stream) {
                            serve(stream, &requests, &answers);
                        }
                    }
                    None => {
                        serve(stream, &requests, &answers);
                    }
                }
            }
        });
        collector
    }

    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().expect("requests").clone()
    }
}

/// A service in a directory of its own, with short waits.
pub struct Board {
    pub dir: tempfile::TempDir,
    pub queue: Arc<Queue>,
}

impl Board {
    pub fn new() -> Self {
        Board {
            dir: tempfile::tempdir().expect("dir"),
            queue: Arc::default(),
        }
    }

    pub fn paths(&self) -> Paths {
        Paths {
            settings: self.dir.path().join("otlp.json"),
            headers: self.dir.path().join("otlp_headers_key.pem"),
        }
    }

    pub fn service(&self) -> OtlpService {
        OtlpService::new(
            self.paths(),
            self.dir.path().join("no-kmsg"),
            self.queue.clone(),
            Timing {
                flush: Duration::from_millis(20),
                backoff_first: Duration::from_millis(20),
                backoff_max: Duration::from_millis(80),
                request: Duration::from_secs(5),
            },
        )
    }
}

pub fn on(endpoint: &str) -> Change {
    Change {
        enabled: true,
        endpoint: Some(endpoint.to_string()),
        ca_certificate: None,
        headers: None,
        include_kernel: Some(false),
    }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never: {what}");
}

#[tokio::test]
async fn off_runs_nothing_and_on_sends_protobuf() {
    let collector = Collector::start(&[]);
    let board = Board::new();
    let service = board.service();
    assert_eq!(service.running(), (false, false));
    board.queue.push(record("before it is on"));
    assert_eq!(board.queue.footprint(), (0, 0, 0));

    let mut change = on(&collector.url);
    change.headers = Some([("Authorization".to_string(), "Bearer s3cret".to_string())].into());
    service.configure(change).expect("on");
    assert_eq!(service.running(), (true, false));
    board.queue.push(record("hello"));
    until("sent", || service.view().status.sent == 1).await;

    let request = collector.requests().remove(0);
    assert!(
        request.head.starts_with("post /v1/logs "),
        "{}",
        request.head
    );
    assert!(request
        .head
        .contains("content-type: application/x-protobuf"));
    assert!(request.head.contains("authorization: bearer s3cret"));
    assert_eq!(decode::bodies(&request.body), ["hello"]);
    let resource = decode::one(&decode::one(&request.body, 1), 1);
    let attributes = decode::key_values(&resource, 1);
    assert!(attributes.contains(&"service.name=bmcd".to_string()));
    let view = service.view();
    assert!(view.status.last_success.is_some());
    assert_eq!(view.header_names, ["authorization"]);
    assert!(!serde_json::to_string(&view).unwrap().contains("s3cret"));
    assert!(!format!("{view:?}").contains("s3cret"));

    let mut change = on(&collector.url);
    change.enabled = false;
    service.configure(change).expect("off");
    assert_eq!(service.running(), (false, false));
    assert_eq!(board.queue.footprint(), (0, 0, 0));
}

#[tokio::test]
async fn a_busy_or_absent_server_gets_the_batch_again() {
    let collector = Collector::start(&[
        "503 Service Unavailable",
        "429 Too Many Requests\r\nretry-after: 1",
    ]);
    let board = Board::new();
    let service = board.service();
    service.configure(on(&collector.url)).expect("on");
    board.queue.push(record("kept"));
    let started = std::time::Instant::now();
    until("sent", || service.view().status.sent >= 1).await;
    assert!(started.elapsed() >= Duration::from_secs(1), "Retry-After");
    let requests = collector.requests();
    assert!(requests.len() >= 3);
    for request in &requests[..3] {
        assert_eq!(decode::bodies(&request.body), ["kept"]);
    }
    assert_eq!(service.view().status.dropped, 0);
}

#[tokio::test]
async fn a_refused_batch_is_dropped_counted_and_reported() {
    let collector = Collector::start(&["400 Bad Request"]);
    let board = Board::new();
    let service = board.service();
    service.configure(on(&collector.url)).expect("on");
    board.queue.push(record("refused"));
    until("refused", || service.view().status.dropped == 1).await;
    assert_eq!(
        service.view().status.last_error.as_deref(),
        Some("the server refused the request (4xx)")
    );
    board.queue.push(record("accepted"));
    until("reported", || collector.requests().len() == 3).await;
    let bodies: Vec<_> = collector
        .requests()
        .iter()
        .map(|r| decode::bodies(&r.body))
        .collect();
    assert_eq!(
        bodies,
        [
            vec!["refused"],
            vec!["accepted"],
            vec!["1 log records were dropped"]
        ]
    );
}

#[tokio::test]
async fn the_test_record_says_what_happened() {
    let collector = Collector::start(&["401 Unauthorized", "307 Temporary Redirect"]);
    let board = Board::new();
    let service = board.service();
    assert!(service.test().await.is_err(), "no endpoint");
    let mut change = on(&collector.url);
    change.enabled = false;
    service.configure(change).expect("stored");

    let refused = service.test().await.expect("tried");
    assert_eq!((refused.ok, refused.status), (false, Some(401)));
    let redirected = service.test().await.expect("tried");
    assert_eq!(
        redirected.error,
        Some("the server redirects, which is not followed")
    );
    let accepted = service.test().await.expect("tried");
    assert_eq!((accepted.ok, accepted.status), (true, Some(200)));
    assert_eq!(service.running(), (false, false), "a test starts nothing");
    assert_eq!(
        decode::bodies(&collector.requests()[2].body),
        ["test record from bmcd"]
    );
}

#[tokio::test]
async fn stored_headers_do_not_follow_to_another_server() {
    let board = Board::new();
    let service = board.service();
    let change = |endpoint: &str| {
        let mut change = on(endpoint);
        change.enabled = false;
        change
    };
    let secret = || Some([("x-key".to_string(), "s3cret".to_string())].into());
    let mut first = change("https://logs.example.com/v1/logs");
    first.headers = secret();
    service.configure(first).expect("stored");

    // Another path on the same server, and the default port spelt out.
    service
        .configure(change("https://logs.example.com:443/other"))
        .expect("stored");
    assert_eq!(service.view().header_names, ["x-key"]);

    for other in [
        "http://logs.example.com/v1/logs",
        "https://other.example.com/v1/logs",
        "https://logs.example.com:4318/v1/logs",
    ] {
        let mut first = change("https://logs.example.com/v1/logs");
        first.headers = secret();
        service.configure(first).expect("stored");
        service.configure(change(other)).expect("stored");
        assert!(service.view().header_names.is_empty(), "{other}");
        assert!(!board.paths().headers.exists(), "{other}");
    }
}

#[tokio::test]
async fn broken_settings_mean_off_and_a_put_mends_them() {
    let board = Board::new();
    std::fs::write(board.paths().settings, "{").expect("write");
    let service = board.service();
    assert_eq!(service.running(), (false, false));
    let view = service.view();
    assert!(!view.enabled);
    assert_eq!(
        view.status.last_error.as_deref(),
        Some("the stored settings cannot be read")
    );
    assert!(service.configure(on("")).is_err());
    service
        .configure(on("http://192.0.2.1/v1/logs"))
        .expect("on");
    assert_eq!(service.view().status.last_error, None);
    // And it is read back at the next start.
    assert_eq!(board.service().running(), (true, false));
}

#[tokio::test]
async fn stopping_sends_what_is_queued() {
    let collector = Collector::start(&[]);
    let board = Board::new();
    let service = OtlpService::new(
        board.paths(),
        board.dir.path().join("no-kmsg"),
        board.queue.clone(),
        Timing {
            flush: Duration::from_secs(600),
            ..Timing::default()
        },
    );
    service.configure(on(&collector.url)).expect("on");
    board.queue.push(record("last words"));
    service.shutdown().await;
    assert_eq!(
        decode::bodies(&collector.requests()[0].body),
        ["last words"]
    );
    assert_eq!(service.running(), (false, false));
}

#[tokio::test]
async fn stopping_does_not_wait_for_a_server_that_is_gone() {
    // Accepts and never answers.
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let url = format!("http://{}/", listener.local_addr().expect("address"));
    let board = Board::new();
    let service = board.service();
    service.configure(on(&url)).expect("on");
    board.queue.push(record("x"));
    let started = std::time::Instant::now();
    service.shutdown().await;
    assert!(started.elapsed() < Duration::from_secs(4));
}

/// A self-signed certificate for 127.0.0.1.
fn tls() -> (SslAcceptor, String) {
    use openssl::x509::extension::{BasicConstraints, SubjectAlternativeName};
    use openssl::x509::{X509NameBuilder, X509};
    let group =
        openssl::ec::EcGroup::from_curve_name(openssl::nid::Nid::X9_62_PRIME256V1).expect("curve");
    let key = PKey::from_ec_key(openssl::ec::EcKey::generate(&group).expect("key")).expect("key");
    let mut name = X509NameBuilder::new().expect("name");
    name.append_entry_by_text("CN", "collector.example.com")
        .expect("name");
    let name = name.build();
    let mut cert = X509::builder().expect("builder");
    cert.set_version(2).expect("version");
    cert.set_subject_name(&name).expect("subject");
    cert.set_issuer_name(&name).expect("issuer");
    cert.set_pubkey(&key).expect("key");
    cert.set_not_before(&Asn1Time::days_from_now(0).expect("time"))
        .expect("time");
    cert.set_not_after(&Asn1Time::days_from_now(1).expect("time"))
        .expect("time");
    cert.append_extension(BasicConstraints::new().critical().ca().build().expect("ca"))
        .expect("ca");
    let san = SubjectAlternativeName::new()
        .ip("127.0.0.1")
        .build(&cert.x509v3_context(None, None))
        .expect("san");
    cert.append_extension(san).expect("san");
    cert.sign(&key, openssl::hash::MessageDigest::sha256())
        .expect("sign");
    let cert = cert.build();
    let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).expect("acceptor");
    acceptor.set_private_key(&key).expect("key");
    acceptor.set_certificate(&cert).expect("certificate");
    let pem = String::from_utf8(cert.to_pem().expect("pem")).expect("text");
    (acceptor.build(), pem)
}

#[tokio::test]
async fn tls_is_checked_against_the_given_ca() {
    let (acceptor, ca) = tls();
    let collector = Collector::listen(&[], Some(acceptor));
    let board = Board::new();
    let service = board.service();
    let mut change = on(&collector.url);
    change.enabled = false;
    service.configure(change).expect("stored");
    let refused = service.test().await.expect("tried");
    assert_eq!((refused.ok, refused.status), (false, None));
    assert!(collector.requests().is_empty());

    let mut change = on(&collector.url);
    change.enabled = false;
    change.ca_certificate = Some(Some(ca));
    service.configure(change).expect("stored");
    assert!(service.test().await.expect("tried").ok);
}
