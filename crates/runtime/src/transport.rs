use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::Duration;

use lsm_raft_core::error::{KvError, NodeId, Result};
use lsm_raft_core::raft::RaftMessage;

/// Maximum TCP RPC frame payload (64 MiB).
const MAX_RPC_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Minimal length-prefixed (`u32 LE`) TCP transport for [`RaftMessage`].
pub struct TcpRaftTransport {
    listen_addr: SocketAddr,
    peers: BTreeMap<NodeId, SocketAddr>,
    rx: Receiver<RaftMessage>,
    _accept_handle: Option<thread::JoinHandle<()>>,
}

impl TcpRaftTransport {
    pub fn bind(listen_addr: SocketAddr, peers: BTreeMap<NodeId, SocketAddr>) -> Result<Self> {
        let listener = TcpListener::bind(listen_addr)
            .map_err(|e| KvError::Io(format!("tcp bind {listen_addr} failed: {e}")))?;
        let actual_addr = listener
            .local_addr()
            .map_err(|e| KvError::Io(format!("local_addr failed: {e}")))?;
        let (tx, rx) = mpsc::channel();
        let handle = thread::spawn(move || accept_loop(listener, tx));
        Ok(Self {
            listen_addr: actual_addr,
            peers,
            rx,
            _accept_handle: Some(handle),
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

    pub fn send(&self, msg: &RaftMessage) -> Result<()> {
        let Some(&addr) = self.peers.get(&msg.to) else {
            return Err(KvError::InvalidArgument(format!(
                "unknown peer node id {}",
                msg.to
            )));
        };
        let encoded = msg.encode();
        let len = u32::try_from(encoded.len())
            .map_err(|_| KvError::InvalidArgument("RPC payload overflows u32".into()))?;
        let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(100))
            .map_err(|e| KvError::Io(format!("tcp connect {addr} failed: {e}")))?;
        let _ = stream.set_write_timeout(Some(Duration::from_millis(200)));
        stream
            .write_all(&len.to_le_bytes())
            .and_then(|_| stream.write_all(&encoded))
            .map_err(|e| KvError::Io(format!("tcp write failed: {e}")))?;
        Ok(())
    }
}

fn accept_loop(listener: TcpListener, tx: Sender<RaftMessage>) {
    for stream in listener.incoming().flatten() {
        let tx_clone = tx.clone();
        thread::spawn(move || {
            let _ = read_stream_messages(stream, tx_clone);
        });
    }
}

fn read_stream_messages(mut stream: TcpStream, tx: Sender<RaftMessage>) -> std::io::Result<()> {
    let mut len_buf = [0u8; 4];
    loop {
        if stream.read_exact(&mut len_buf).is_err() {
            return Ok(());
        }
        let len = u32::from_le_bytes(len_buf) as usize;
        if len == 0 || len > MAX_RPC_FRAME_BYTES {
            return Ok(());
        }
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body)?;
        if let Ok(msg) = RaftMessage::decode(&body)
            && tx.send(msg).is_err()
        {
            return Ok(());
        }
    }
}
