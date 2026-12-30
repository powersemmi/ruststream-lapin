//! Interrupts test connections without touching the `RabbitMQ` server or other tests.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use lapin::uri::AMQPUri;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::yield_now;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout as timeout_future;

/// An AMQP method as the class and method numbers of the protocol.
pub(super) type Method = (u16, u16);

/// The client asks for a channel.
#[allow(dead_code)] // Recovery suites do not watch the protocol.
pub(super) const CHANNEL_OPEN: Method = (20, 10);
/// The client closes a channel.
#[allow(dead_code)]
pub(super) const CHANNEL_CLOSE: Method = (20, 40);
/// The client publishes a message.
#[allow(dead_code)]
pub(super) const BASIC_PUBLISH: Method = (60, 40);
/// The server confirms a publish.
#[allow(dead_code)]
pub(super) const BASIC_ACK: Method = (60, 80);
/// The server answers that a consumer is up.
#[allow(dead_code)]
pub(super) const BASIC_CONSUME_OK: Method = (60, 21);
/// The client asks for a commit.
#[allow(dead_code)]
pub(super) const TX_COMMIT: Method = (90, 20);
/// The server answers that it committed.
#[allow(dead_code)]
pub(super) const TX_COMMIT_OK: Method = (90, 21);
/// The client asks for a rollback.
#[allow(dead_code)]
pub(super) const TX_ROLLBACK: Method = (90, 30);
/// The server answers that it rolled back.
#[allow(dead_code)]
pub(super) const TX_ROLLBACK_OK: Method = (90, 31);

/// The methods that have crossed the proxy, in either direction.
type Seen = Arc<Mutex<Vec<Method>>>;

pub(super) struct Proxy {
    pub(super) url: String,
    #[allow(dead_code)]
    control: watch::Sender<(bool, u64)>,
    hold: watch::Sender<bool>,
    seen: Seen,
    lose: Arc<AtomicUsize>,
    task: JoinHandle<()>,
    accepted: Arc<AtomicUsize>,
    active: Arc<AtomicUsize>,
}

#[allow(dead_code)] // Recovery suites use different proxy controls.
impl Proxy {
    pub(super) async fn new(url: &str) -> Self {
        Self::start(url, true).await
    }

    /// Refuse TCP connections until brought online, without resetting an AMQP handshake.
    pub(super) async fn new_offline(url: &str) -> Self {
        Self::start(url, false).await
    }

    async fn start(url: &str, online: bool) -> Self {
        let uri: AMQPUri = url.parse().expect("test AMQP URI");
        assert_eq!(
            uri.scheme.to_string(),
            "amqp",
            "the test proxy forwards plaintext AMQP"
        );
        let upstream = (uri.authority.host.clone(), uri.authority.port);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy bind");
        let address = listener.local_addr().expect("proxy address");
        let port = address.port();
        let mut listener = online.then_some(listener);
        let mut proxied = uri;
        "127.0.0.1".clone_into(&mut proxied.authority.host);
        proxied.authority.port = port;
        let (control, mut changes) = watch::channel((online, 0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let totals = Arc::clone(&accepted);
        let open = Arc::clone(&active);
        let (hold, gate) = watch::channel(false);
        let seen = Seen::default();
        let watched = Arc::clone(&seen);
        let lose = Arc::new(AtomicUsize::new(0));
        let drops = Arc::clone(&lose);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    result = async { listener.as_ref().expect("online listener").accept().await }, if listener.is_some() => {
                        let (client, _) = result.expect("proxy accept");
                        if !changes.borrow().0 { continue; }
                        let upstream = upstream.clone();
                        let mut disconnected = changes.clone();
                        let gate = gate.clone();
                        let watched = Arc::clone(&watched);
                        let drops = Arc::clone(&drops);
                        connections.spawn(async move {
                            tokio::select! {
                                _ = disconnected.changed() => {}
                                () = async {
                                    let server = TcpStream::connect(upstream).await.expect("proxy upstream");
                                    let (from_client, to_client) = client.into_split();
                                    let (from_server, to_server) = server.into_split();
                                    // The client opens with an 8 byte protocol header, not a frame.
                                    let requests = Frames::new(8, Arc::clone(&watched), None);
                                    let replies = Frames::new(0, watched, Some(drops));
                                    tokio::join!(
                                        forward(from_client, to_server, requests, None),
                                        forward(from_server, to_client, replies, Some(gate)),
                                    );
                                } => {}
                            }
                        });
                        open.store(connections.len(), Ordering::Release);
                        totals.fetch_add(1, Ordering::Release);
                    }
                    notification = changes.changed() => {
                        if notification.is_err() { return; }
                        connections.abort_all();
                        if listener.is_none() && changes.borrow().0 {
                            listener = Some(TcpListener::bind(address).await.expect("proxy online bind"));
                        }
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
                open.store(connections.len(), Ordering::Release);
            }
        });
        Self {
            url: proxied.to_string(),
            control,
            hold,
            seen,
            lose,
            task,
            accepted,
            active,
        }
    }

    pub(super) fn connections(&self) -> (usize, usize) {
        (
            self.accepted.load(Ordering::Acquire),
            self.active.load(Ordering::Acquire),
        )
    }

    /// Keeps what the server sends from the client until [`release_replies`](Self::release_replies),
    /// while what the client sends still reaches the server.
    pub(super) fn hold_replies(&self) {
        self.hold.send_replace(true);
    }

    pub(super) fn release_replies(&self) {
        self.hold.send_replace(false);
    }

    /// The next publisher confirm the server sends never reaches the client. It still counts as
    /// [`seen`](Self::seen).
    pub(super) fn lose_next_confirm(&self) {
        self.lose.fetch_add(1, Ordering::Release);
    }

    /// How many times `method` has reached the proxy, a held reply included.
    pub(super) fn seen(&self, method: Method) -> usize {
        let seen = self.seen.lock().expect("proxy methods");
        seen.iter().filter(|seen| **seen == method).count()
    }

    pub(super) fn offline(&self) {
        self.control.send_modify(|(online, epoch)| {
            *online = false;
            *epoch += 1;
        });
    }

    pub(super) fn online(&self) {
        self.control.send_modify(|(online, epoch)| {
            *online = true;
            *epoch += 1;
        });
    }

    pub(super) async fn wait_for(&self, condition: impl Fn() -> bool + Send + Sync) {
        timeout_future(Duration::from_secs(30), async {
            while !condition() {
                yield_now().await;
            }
        })
        .await
        .expect("connection state within timeout");
    }
}

/// Reads the methods out of one direction of an AMQP connection, and hands on its whole frames.
struct Frames {
    skip: usize,
    buffer: Vec<u8>,
    seen: Seen,
    /// How many publisher confirms are still to be left out.
    lose: Option<Arc<AtomicUsize>>,
}

impl Frames {
    fn new(skip: usize, seen: Seen, lose: Option<Arc<AtomicUsize>>) -> Self {
        Self {
            skip,
            buffer: Vec::new(),
            seen,
            lose,
        }
    }

    fn lost(&self, method: Method) -> bool {
        method == BASIC_ACK
            && self.lose.as_ref().is_some_and(|lose| {
                lose.fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
            })
    }

    /// What of `bytes` and of what was kept before them goes on to the other side.
    fn read(&mut self, bytes: &[u8]) -> Vec<u8> {
        let skipped = self.skip.min(bytes.len());
        self.skip -= skipped;
        let mut onward = bytes[..skipped].to_vec();
        self.buffer.extend_from_slice(&bytes[skipped..]);
        // A frame is a type, a channel, a payload size, the payload and an end octet.
        while let Some(header) = self.buffer.first_chunk::<7>() {
            let size = u32::from_be_bytes([header[3], header[4], header[5], header[6]]);
            let length = 8 + size as usize;
            if self.buffer.len() < length {
                break;
            }
            let lost = if header[0] == 1 {
                let method = (
                    u16::from_be_bytes([self.buffer[7], self.buffer[8]]),
                    u16::from_be_bytes([self.buffer[9], self.buffer[10]]),
                );
                self.seen.lock().expect("proxy methods").push(method);
                self.lost(method)
            } else {
                false
            };
            let frame = self.buffer.drain(..length);
            if !lost {
                onward.extend(frame);
            }
        }
        onward
    }
}

/// Copies one direction until it ends, noting its methods and writing nothing while `held` says
/// so. Reading goes on meanwhile, so a held method is still seen.
async fn forward(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut frames: Frames,
    mut held: Option<watch::Receiver<bool>>,
) {
    let (queue, mut queued) = mpsc::unbounded_channel::<Vec<u8>>();
    let read = async move {
        let mut chunk = vec![0; 64 * 1024];
        while let Ok(read @ 1..) = from.read(&mut chunk).await {
            if queue.send(frames.read(&chunk[..read])).is_err() {
                break;
            }
        }
    };
    let write = async move {
        while let Some(bytes) = queued.recv().await {
            if let Some(held) = &mut held
                && held.wait_for(|held| !*held).await.is_err()
            {
                break;
            }
            if to.write_all(&bytes).await.is_err() {
                break;
            }
        }
        let _ = to.shutdown().await;
    };
    tokio::join!(read, write);
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}
