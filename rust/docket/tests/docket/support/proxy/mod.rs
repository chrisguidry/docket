//! A TCP proxy in front of Redis that fails chosen commands, for testing
//! what docket does when Redis refuses a command or goes away.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::watch;
use tokio::task::JoinSet;

use resp::{has_message, parse_command, reply_end};
use rules::{Injection, Rule, Sends};

mod resp;
mod rules;

#[derive(Default)]
struct State {
    rules: Vec<Rule>,
    cut: bool,
    /// Drops every command without an answer, as if Redis stopped
    /// answering without closing its connections.
    silent: bool,
    /// Passes nothing either way, and holds connections open, old and new.
    frozen: Arc<AtomicBool>,
    /// Passes no published messages to RESP2 subscribers.
    isolated: Arc<AtomicBool>,
    /// Goes silent at the command with this upper-case name once this many
    /// of them have passed.
    silence_after: Option<(Vec<u8>, usize)>,
    connections: JoinSet<()>,
    /// How many of each command reached Redis, by upper-case name.
    counts: std::collections::HashMap<String, usize>,
    /// How many of each command reached Redis on a connection that had
    /// subscribed, by upper-case name.
    subscriber_counts: std::collections::HashMap<String, usize>,
    /// How many reads from a client carried each command, by upper-case
    /// name.  A client writes a pipeline at once and waits for its replies,
    /// so a small pipeline arrives in one read.
    batches: std::collections::HashMap<String, usize>,
    /// Keeps the commands with this upper-case name from Redis while it is
    /// set, with everything after them on their connections.
    held: watch::Sender<Option<String>>,
    /// Ends every subscribed connection, and only those.
    drop_subscribers: Arc<tokio::sync::Notify>,
}

impl State {
    /// Whether this command goes unanswered, spending one of the commands
    /// that `silence_after` lets through.
    fn silences(&mut self, name: &[u8]) -> bool {
        if let Some((command, left)) = self.silence_after.as_mut()
            && command == name
        {
            if *left == 0 {
                self.silence_after = None;
                self.silent = true;
            } else {
                *left -= 1;
            }
        }
        self.silent || self.frozen.load(Ordering::SeqCst)
    }

    /// What the proxy does in place of this command's reply, when a rule
    /// picks it, spending one of the rule's replies.
    fn failure(&mut self, args: &[Vec<u8>], name: &[u8], subscribed: bool) -> Option<Injection> {
        let rule = self.rules.iter_mut().find(|rule| {
            rule.times > 0 && (subscribed || !rule.subscribers_only) && (rule.matches)(args)
        })?;
        rule.times -= 1;
        let name = String::from_utf8_lossy(name);
        let generic = format!("-ERR injected failure for {name}\r\n").into_bytes();
        Some(Injection {
            reply: rule.reply.clone().unwrap_or(generic),
            close: rule.close,
            delay: rule.delay,
            sends: rule.sends,
        })
    }
}

pub struct Proxy {
    address: SocketAddr,
    /// The upstream URL's credentials, which docket still sends through
    /// the proxy.
    userinfo: Option<String>,
    state: Arc<Mutex<State>>,
}

impl Proxy {
    /// A proxy in front of the Redis at `upstream`, a `host:port`.
    pub async fn start(upstream: String, userinfo: Option<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        tokio::spawn(accept(listener, upstream, Arc::clone(&state)));
        Self {
            address,
            userinfo,
            state,
        }
    }

    /// The URL of the proxy.
    pub fn url(&self) -> String {
        match &self.userinfo {
            Some(userinfo) => format!("redis://{userinfo}@{}/0", self.address),
            None => format!("redis://{}/0", self.address),
        }
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Drops every connection and refuses new ones, as if Redis went away.
    pub fn cut(&self) {
        let mut state = self.state.lock().unwrap();
        state.cut = true;
        state.connections.abort_all();
    }

    /// Drops every command from now on without an answer, on the open
    /// connections and on new ones.
    pub fn silence(&self) {
        self.state.lock().unwrap().silent = true;
    }

    /// Answers the next `times` commands named `command`, then goes silent
    /// as `silence` does, from the one after them on.
    pub fn silence_after(&self, command: &str, times: usize) {
        let command = command.to_ascii_uppercase().into_bytes();
        self.state.lock().unwrap().silence_after = Some((command, times));
    }

    /// Passes nothing either way from now on, and holds every connection
    /// open, old and new, as an address does when the node behind it is
    /// replaced without closing the connections to it.
    pub fn freeze(&self) {
        self.state
            .lock()
            .unwrap()
            .frozen
            .store(true, Ordering::SeqCst);
    }

    /// Accepts connections and answers commands again.
    pub fn heal(&self) {
        let mut state = self.state.lock().unwrap();
        state.cut = false;
        state.silent = false;
    }

    /// Holds every command named `command` back from Redis, and what its
    /// connection sends after it, until `release`.  Other connections work.
    pub fn hold(&self, command: &str) {
        let command = command.to_ascii_uppercase();
        self.state.lock().unwrap().held.send_replace(Some(command));
    }

    /// Sends Redis what `hold` held back.
    pub fn release(&self) {
        self.state.lock().unwrap().held.send_replace(None);
    }

    /// Drops every connection that has subscribed to a channel, as if Redis
    /// dropped only the subscriptions.
    pub fn drop_subscribers(&self) {
        self.state.lock().unwrap().drop_subscribers.notify_waiters();
    }

    /// How many reads from a client carried a command named `command`, which
    /// is how many pipelines carried it, when the pipelines are small.
    pub fn batches(&self, command: &str) -> usize {
        let state = self.state.lock().unwrap();
        state
            .batches
            .get(&command.to_ascii_uppercase())
            .copied()
            .unwrap_or(0)
    }

    /// How many commands named `command` reached the proxy, failed or not.
    pub fn count(&self, command: &str) -> usize {
        let state = self.state.lock().unwrap();
        state
            .counts
            .get(&command.to_ascii_uppercase())
            .copied()
            .unwrap_or(0)
    }

    /// How many commands named `command` reached the proxy, failed or not,
    /// on connections that had subscribed.
    pub fn count_on_subscribers(&self, command: &str) -> usize {
        let state = self.state.lock().unwrap();
        state
            .subscriber_counts
            .get(&command.to_ascii_uppercase())
            .copied()
            .unwrap_or(0)
    }
}

async fn accept(listener: TcpListener, upstream: String, state: Arc<Mutex<State>>) {
    while let Ok((client, _)) = listener.accept().await {
        let mut locked = state.lock().unwrap();
        if locked.cut {
            continue;
        }
        if locked.frozen.load(Ordering::SeqCst) {
            locked.connections.spawn(async move {
                let _held = client;
                std::future::pending::<()>().await;
            });
            continue;
        }
        let upstream = upstream.clone();
        let shared = Arc::clone(&state);
        locked.connections.spawn(async move {
            if let Ok(server) = TcpStream::connect(&upstream).await {
                relay(client, server, shared).await;
            }
        });
    }
}

/// What the client gets for one command, in the order it sent them.
enum Pending {
    /// The next reply from Redis.
    Forwarded,
    /// The next reply from Redis, which the client never gets: the reply to
    /// the first of a command that the proxy sent twice.
    Swallowed,
    /// An error the proxy made up.
    Injected(Vec<u8>),
    /// The next reply from Redis, which the client gets as this one after
    /// this wait.
    Replaced(Vec<u8>, Duration),
}

/// One proxied connection's shared state.
struct Connection {
    pending: Mutex<VecDeque<Pending>>,
    /// Set once the client asks for RESP3 with `HELLO 3`.  Under RESP3,
    /// Redis marks each message that answers no command as a push.
    resp3: AtomicBool,
    /// Set once the client subscribes.
    subscribed: AtomicBool,
    /// The proxy's `frozen`: while set, Redis's bytes go nowhere.
    frozen: Arc<AtomicBool>,
    /// The proxy's `isolated`.
    isolated: Arc<AtomicBool>,
    to_client: UnboundedSender<Vec<u8>>,
}

impl Connection {
    /// Whether the proxy forwards Redis's bytes untouched.  A subscribed
    /// RESP2 connection receives messages that look like replies but answer
    /// no command, so the proxy can no longer pair replies with commands.
    fn transparent(&self) -> bool {
        self.subscribed.load(Ordering::SeqCst) && !self.resp3.load(Ordering::SeqCst)
    }
}

/// The commands whose replies under RESP3 are pushes, one per channel or
/// pattern, rather than a reply.
const SUBSCRIBE_COMMANDS: [&[u8]; 4] =
    [b"SUBSCRIBE", b"PSUBSCRIBE", b"UNSUBSCRIBE", b"PUNSUBSCRIBE"];

async fn relay(client: TcpStream, server: TcpStream, state: Arc<Mutex<State>>) {
    let (client_read, mut client_write) = client.into_split();
    let (server_read, server_write) = server.into_split();
    let (to_client, mut outgoing) = unbounded_channel::<Vec<u8>>();
    let (frozen, isolated) = {
        let state = state.lock().unwrap();
        (Arc::clone(&state.frozen), Arc::clone(&state.isolated))
    };
    let connection = Arc::new(Connection {
        pending: Mutex::new(VecDeque::new()),
        resp3: AtomicBool::new(false),
        subscribed: AtomicBool::new(false),
        frozen,
        isolated,
        to_client,
    });

    let writer = tokio::spawn(async move {
        while let Some(bytes) = outgoing.recv().await {
            if bytes.is_empty() || client_write.write_all(&bytes).await.is_err() {
                break;
            }
        }
    });
    let replies = tokio::spawn(replies(server_read, Arc::clone(&connection)));
    let drop_subscribers = Arc::clone(&state.lock().unwrap().drop_subscribers);
    let dropped = async {
        loop {
            drop_subscribers.notified().await;
            if connection.subscribed.load(Ordering::SeqCst) {
                break;
            }
        }
    };
    tokio::select! {
        () = commands(client_read, server_write, &connection, &state) => {}
        () = dropped => {}
    }
    replies.abort();
    writer.abort();
}

/// Passes Redis's replies to the client, with injected errors in place.
/// A RESP3 push answers no command, so it passes through without taking a
/// command's place.
async fn replies(mut server: OwnedReadHalf, connection: Arc<Connection>) {
    let mut buffer = Vec::new();
    let mut chunk = vec![0u8; 16384];
    while let Ok(read @ 1..) = server.read(&mut chunk).await {
        if connection.frozen.load(Ordering::SeqCst) {
            continue;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if connection.transparent() {
            let bytes = std::mem::take(&mut buffer);
            if !(connection.isolated.load(Ordering::SeqCst) && has_message(&bytes)) {
                let _ = connection.to_client.send(bytes);
            }
            continue;
        }
        while let Some(length) = reply_end(&buffer, 0) {
            let mut out: Vec<u8> = buffer.drain(..length).collect();
            if out[0] == b'>' {
                let _ = connection.to_client.send(out);
                continue;
            }
            // The entry stays at the front of the line while its reply waits,
            // so that no injected reply overtakes it.
            let delay = match connection.pending.lock().unwrap().front() {
                Some(Pending::Replaced(_, delay)) => *delay,
                _ => Duration::ZERO,
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let mut pending = connection.pending.lock().unwrap();
            match pending.pop_front() {
                Some(Pending::Replaced(reply, _)) => out = reply,
                Some(Pending::Swallowed) => continue,
                _ => {}
            }
            // Injected errors wait until the replies ahead of them arrive.
            while let Some(Pending::Injected(_)) = pending.front() {
                if let Some(Pending::Injected(error)) = pending.pop_front() {
                    out.extend(error);
                }
            }
            let _ = connection.to_client.send(out);
        }
    }
}

/// Sends a command that a rule picked to Redis once or twice, and queues
/// what the client gets in place of Redis's replies.
fn forward_injected(
    connection: &Connection,
    injection: &Injection,
    raw: &[u8],
    forward: &mut Vec<u8>,
) {
    let mut pending = connection.pending.lock().unwrap();
    if injection.sends == Sends::Twice {
        pending.push_back(Pending::Swallowed);
        pending.push_back(Pending::Forwarded);
        forward.extend(raw);
    } else {
        pending.push_back(Pending::Replaced(injection.reply.clone(), injection.delay));
    }
    forward.extend(raw);
}

/// Reads the client's commands, and forwards each one or fails it.
async fn commands(
    mut client: OwnedReadHalf,
    mut server: OwnedWriteHalf,
    connection: &Connection,
    state: &Mutex<State>,
) {
    let mut buffer = Vec::new();
    let mut chunk = vec![0u8; 16384];
    while let Ok(read @ 1..) = client.read(&mut chunk).await {
        buffer.extend_from_slice(&chunk[..read]);
        let mut forward = Vec::new();
        let mut names = std::collections::HashSet::new();
        while let Some((length, args)) = parse_command(&buffer) {
            let raw: Vec<u8> = buffer.drain(..length).collect();
            let name = args
                .first()
                .map(|arg| arg.to_ascii_uppercase())
                .unwrap_or_default();
            if state.lock().unwrap().silences(&name) {
                continue;
            }
            let command = String::from_utf8_lossy(&name).into_owned();
            let subscribed = connection.subscribed.load(Ordering::SeqCst);
            {
                let mut state = state.lock().unwrap();
                *state.counts.entry(command.clone()).or_default() += 1;
                if name == b"EVALSHA"
                    && let Some(sha) = args.get(1)
                {
                    let script = format!("EVALSHA {}", String::from_utf8_lossy(sha));
                    *state.counts.entry(script.to_ascii_uppercase()).or_default() += 1;
                }
                if subscribed {
                    *state.subscriber_counts.entry(command.clone()).or_default() += 1;
                }
            }
            names.insert(command);
            let failure = if connection.transparent() {
                None
            } else {
                state.lock().unwrap().failure(&args, &name, subscribed)
            };
            if let Some(injection) = &failure
                && injection.close
            {
                // An empty message tells the writer to close the connection.
                let _ = connection.to_client.send(injection.reply.clone());
                let _ = connection.to_client.send(Vec::new());
                continue;
            }
            if let Some(injection) = &failure
                && injection.sends != Sends::Never
            {
                forward_injected(connection, injection, &raw, &mut forward);
                continue;
            }
            if let Some(injection) = &failure
                && !injection.delay.is_zero()
            {
                tokio::time::sleep(injection.delay).await;
            }
            let Some(Injection { reply: error, .. }) = failure else {
                if name == b"HELLO" && args.get(1).is_some_and(|version| version == b"3") {
                    connection.resp3.store(true, Ordering::SeqCst);
                }
                if name == b"SUBSCRIBE" || name == b"PSUBSCRIBE" {
                    connection.subscribed.store(true, Ordering::SeqCst);
                }
                let pushed = connection.resp3.load(Ordering::SeqCst)
                    && SUBSCRIBE_COMMANDS.contains(&name.as_slice());
                if !pushed {
                    connection
                        .pending
                        .lock()
                        .unwrap()
                        .push_back(Pending::Forwarded);
                }
                forward.extend(raw);
                continue;
            };
            let mut pending = connection.pending.lock().unwrap();
            if pending.is_empty() {
                let _ = connection.to_client.send(error);
            } else {
                pending.push_back(Pending::Injected(error));
            }
        }
        let mut held = {
            let mut state = state.lock().unwrap();
            for name in &names {
                *state.batches.entry(name.clone()).or_default() += 1;
            }
            state.held.subscribe()
        };
        let passes = |held: &Option<String>| !held.iter().any(|name| names.contains(name));
        let _ = held.wait_for(passes).await;
        if !forward.is_empty() && server.write_all(&forward).await.is_err() {
            break;
        }
    }
}
