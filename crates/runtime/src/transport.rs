use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::thread;
use std::time::{Duration, Instant};

use lsm_raft_core::error::{KvError, NodeId, Result};
use lsm_raft_core::raft::RaftMessage;

/// Maximum TCP RPC frame payload (64 MiB).
const MAX_RPC_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Maximum concurrent inbound TCP connections accepted.
const MAX_CONNECTIONS: usize = 64;
/// Bounded inbound message channel capacity.
const INBOUND_CHANNEL_CAP: usize = 4096;
/// Bounded outbound worker queue capacity.
const OUTBOUND_CHANNEL_CAP: usize = 4096;
/// Short socket read timeout so reader threads observe `shutdown` promptly.
const POLL_READ_TIMEOUT: Duration = Duration::from_millis(200);
/// Maximum idle duration without receiving bytes before closing a peer connection.
const IDLE_TIMEOUT: Duration = Duration::from_secs(5);
/// Chunk size used when incrementally reading an inbound frame (avoids upfront 64 MiB alloc).
const READ_CHUNK_BYTES: usize = 64 * 1024;

struct ConnGuard(Arc<AtomicUsize>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Bounded, non-blocking length-prefixed (`u32 LE`) TCP transport for [`RaftMessage`].
pub struct TcpRaftTransport {
    listen_addr: SocketAddr,
    peers: BTreeMap<NodeId, SocketAddr>,
    rx: Receiver<RaftMessage>,
    out_tx: Option<SyncSender<(SocketAddr, Vec<u8>)>>,
    shutdown: Arc<AtomicBool>,
    accept_handle: Option<thread::JoinHandle<()>>,
    send_handle: Option<thread::JoinHandle<()>>,
}

impl TcpRaftTransport {
    pub fn bind(listen_addr: SocketAddr, peers: BTreeMap<NodeId, SocketAddr>) -> Result<Self> {
        let listener = TcpListener::bind(listen_addr)
            .map_err(|e| KvError::Io(format!("tcp bind {listen_addr} failed: {e}")))?;
        let actual_addr = listener
            .local_addr()
            .map_err(|e| KvError::Io(format!("local_addr failed: {e}")))?;
        let _ = listener.set_nonblocking(true);

        let shutdown = Arc::new(AtomicBool::new(false));
        let active_conns = Arc::new(AtomicUsize::new(0));
        let (in_tx, in_rx) = mpsc::sync_channel(INBOUND_CHANNEL_CAP);
        let (out_tx, out_rx) = mpsc::sync_channel(OUTBOUND_CHANNEL_CAP);

        let accept_shutdown = Arc::clone(&shutdown);
        let accept_handle = thread::spawn(move || {
            accept_loop(listener, in_tx, accept_shutdown, active_conns);
        });
        let send_shutdown = Arc::clone(&shutdown);
        let send_handle = thread::spawn(move || {
            send_loop(out_rx, send_shutdown);
        });

        Ok(Self {
            listen_addr: actual_addr,
            peers,
            rx: in_rx,
            out_tx: Some(out_tx),
            shutdown,
            accept_handle: Some(accept_handle),
            send_handle: Some(send_handle),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    pub fn try_recv(&self) -> Option<RaftMessage> {
        self.rx.try_recv().ok()
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Option<RaftMessage> {
        self.rx.recv_timeout(timeout).ok()
    }

    /// Validates frame size and enqueues an outbound RPC onto the bounded background worker
    /// so unreachable peers never block the Raft driver tick loop.
    pub fn send(&self, msg: &RaftMessage) -> Result<()> {
        let Some(&addr) = self.peers.get(&msg.to) else {
            return Err(KvError::InvalidArgument(format!(
                "unknown peer node id {}",
                msg.to
            )));
        };
        let encoded = msg.encode();
        if encoded.is_empty() || encoded.len() > MAX_RPC_FRAME_BYTES {
            return Err(KvError::InvalidArgument(format!(
                "RPC payload {} bytes exceeds frame cap {}",
                encoded.len(),
                MAX_RPC_FRAME_BYTES
            )));
        }
        let Some(out_tx) = &self.out_tx else {
            return Err(KvError::Io("transport is shutting down".into()));
        };
        match out_tx.try_send((addr, encoded)) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                Err(KvError::Io("outbound RPC queue is full".into()))
            }
            Err(TrySendError::Disconnected(_)) => {
                Err(KvError::Io("outbound RPC worker disconnected".into()))
            }
        }
    }
}

impl Drop for TcpRaftTransport {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        drop(self.out_tx.take());
        if let Some(h) = self.accept_handle.take() {
            let _ = h.join();
        }
        if let Some(h) = self.send_handle.take() {
            let _ = h.join();
        }
    }
}

fn send_loop(rx: Receiver<(SocketAddr, Vec<u8>)>, shutdown: Arc<AtomicBool>) {
    while !shutdown.load(Ordering::Acquire) {
        match rx.recv_timeout(Duration::from_millis(50)) {
            Ok((addr, encoded)) => {
                if let Ok(len) = u32::try_from(encoded.len())
                    && let Ok(mut stream) =
                        TcpStream::connect_timeout(&addr, Duration::from_millis(100))
                {
                    let _ = stream.set_write_timeout(Some(Duration::from_millis(200)));
                    let _ = stream
                        .write_all(&len.to_le_bytes())
                        .and_then(|_| stream.write_all(&encoded));
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
}

fn accept_loop(
    listener: TcpListener,
    tx: SyncSender<RaftMessage>,
    shutdown: Arc<AtomicBool>,
    active_conns: Arc<AtomicUsize>,
) {
    while !shutdown.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                let prev = active_conns.fetch_add(1, Ordering::AcqRel);
                if prev >= MAX_CONNECTIONS {
                    active_conns.fetch_sub(1, Ordering::AcqRel);
                    drop(stream);
                    continue;
                }
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_read_timeout(Some(POLL_READ_TIMEOUT));
                let tx_clone = tx.clone();
                let shutdown_clone = Arc::clone(&shutdown);
                let guard = ConnGuard(Arc::clone(&active_conns));
                thread::spawn(move || {
                    let _guard = guard;
                    let _ = read_stream_messages(stream, tx_clone, shutdown_clone, IDLE_TIMEOUT);
                });
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                if shutdown.load(Ordering::Acquire) {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

fn read_exact_with_idle_timeout(
    stream: &mut TcpStream,
    buf: &mut [u8],
    shutdown: &AtomicBool,
    idle_timeout: Duration,
) -> std::io::Result<()> {
    let mut filled = 0usize;
    let mut last_progress = Instant::now();
    while filled < buf.len() {
        if shutdown.load(Ordering::Acquire) {
            return Err(std::io::Error::new(
                ErrorKind::Interrupted,
                "transport shutdown",
            ));
        }
        match stream.read(&mut buf[filled..]) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "peer closed",
                ));
            }
            Ok(n) => {
                filled += n;
                last_progress = Instant::now();
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                if last_progress.elapsed() >= idle_timeout {
                    return Err(std::io::Error::new(
                        ErrorKind::TimedOut,
                        "peer idle timeout",
                    ));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn read_frame_body(
    stream: &mut TcpStream,
    total_len: usize,
    shutdown: &AtomicBool,
    idle_timeout: Duration,
) -> std::io::Result<Vec<u8>> {
    let mut body = Vec::with_capacity(total_len.min(READ_CHUNK_BYTES));
    let mut scratch = [0u8; 8192];
    let mut last_progress = Instant::now();
    while body.len() < total_len {
        if shutdown.load(Ordering::Acquire) {
            return Err(std::io::Error::new(
                ErrorKind::Interrupted,
                "transport shutdown",
            ));
        }
        let want = (total_len - body.len()).min(scratch.len());
        match stream.read(&mut scratch[..want]) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "peer closed before frame completed",
                ));
            }
            Ok(n) => {
                body.extend_from_slice(&scratch[..n]);
                last_progress = Instant::now();
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                if last_progress.elapsed() >= idle_timeout {
                    return Err(std::io::Error::new(
                        ErrorKind::TimedOut,
                        "peer idle timeout during frame body",
                    ));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(body)
}

fn read_stream_messages(
    mut stream: TcpStream,
    tx: SyncSender<RaftMessage>,
    shutdown: Arc<AtomicBool>,
    idle_timeout: Duration,
) -> std::io::Result<()> {
    let mut len_buf = [0u8; 4];
    while !shutdown.load(Ordering::Acquire) {
        if read_exact_with_idle_timeout(&mut stream, &mut len_buf, &shutdown, idle_timeout).is_err()
        {
            return Ok(());
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        if len == 0 || len > MAX_RPC_FRAME_BYTES {
            return Ok(());
        }
        let body = read_frame_body(&mut stream, len, &shutdown, idle_timeout)?;
        if let Ok(msg) = RaftMessage::decode(&body) {
            match tx.try_send(msg) {
                Ok(()) | Err(TrySendError::Full(_)) => {}
                Err(TrySendError::Disconnected(_)) => return Ok(()),
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsm_raft_core::raft::RaftMessagePayload;

    #[test]
    fn partial_length_header_across_poll_timeout_does_not_corrupt_framing() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.set_read_timeout(Some(POLL_READ_TIMEOUT)).unwrap();

        let (tx, rx) = mpsc::sync_channel(4);
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_clone = Arc::clone(&shutdown);
        let reader = thread::spawn(move || {
            let _ = read_stream_messages(server, tx, shutdown_clone, Duration::from_secs(2));
        });

        let msg = RaftMessage {
            from: 1,
            to: 2,
            term: 3,
            payload: RaftMessagePayload::HeartbeatReq {
                leader_commit: 7,
                ctx: 42,
            },
        };
        let encoded = msg.encode();
        let len_bytes = (encoded.len() as u32).to_le_bytes();

        client.write_all(&len_bytes[..2]).unwrap();
        client.flush().unwrap();
        thread::sleep(Duration::from_millis(260));
        client.write_all(&len_bytes[2..]).unwrap();
        client.write_all(&encoded).unwrap();
        client.flush().unwrap();

        let got = rx
            .recv_timeout(Duration::from_secs(1))
            .expect("must reassemble frame across poll timeout");
        assert_eq!(got, msg);

        shutdown.store(true, Ordering::Release);
        drop(client);
        reader.join().unwrap();
    }

    #[test]
    fn idle_connection_closes_after_idle_timeout_and_releases_conn_slot() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        server.set_read_timeout(Some(POLL_READ_TIMEOUT)).unwrap();

        let active_conns = Arc::new(AtomicUsize::new(1));
        let guard = ConnGuard(Arc::clone(&active_conns));
        let (tx, _rx) = mpsc::sync_channel(4);
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_clone = Arc::clone(&shutdown);

        let reader = thread::spawn(move || {
            let _guard = guard;
            let _ = read_stream_messages(server, tx, shutdown_clone, Duration::from_millis(250));
        });

        let start = Instant::now();
        while active_conns.load(Ordering::Acquire) != 0 && start.elapsed() < Duration::from_secs(1) {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(active_conns.load(Ordering::Acquire), 0);
        reader.join().unwrap();
    }
}
