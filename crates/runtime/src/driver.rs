use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lsm_raft_core::env::SeededRng;
use lsm_raft_core::error::{NodeId, Result};
use lsm_raft_core::kv_node::KvNode;
use lsm_raft_core::raft::RaftConfig;
use lsm_raft_core::storage::LsmOptions;

use crate::std_env::StdFs;
use crate::transport::TcpRaftTransport;

/// Thin real-OS driver hosting one Sans-I/O [`KvNode`] over `StdFs` + `TcpRaftTransport`.
pub struct RealNodeDriver {
    pub node: KvNode<StdFs, SeededRng>,
    pub transport: TcpRaftTransport,
    tick_interval: Duration,
    last_tick: Instant,
}

impl RealNodeDriver {
    pub fn open(
        data_dir: impl AsRef<Path>,
        listen_addr: SocketAddr,
        peers: BTreeMap<NodeId, SocketAddr>,
        raft_cfg: RaftConfig,
        lsm_opts: LsmOptions,
        rng_seed: u64,
    ) -> Result<Self> {
        let fs = Arc::new(StdFs::open_dir(data_dir)?);
        let node = KvNode::open(
            fs,
            raft_cfg,
            lsm_opts,
            SeededRng::from_seed_u64(rng_seed),
            SeededRng::from_seed_u64(rng_seed.wrapping_add(1)),
        )?;
        let transport = TcpRaftTransport::bind(listen_addr, peers)?;
        Ok(Self {
            node,
            transport,
            tick_interval: Duration::from_millis(10),
            last_tick: Instant::now(),
        })
    }

    /// Runs one non-blocking poll cycle: drain inbound RPCs, tick if due, flush Ready.
    pub fn poll_once(&mut self) -> Result<()> {
        while let Some(msg) = self.transport.try_recv() {
            let _ = self.node.step(msg);
        }
        if self.last_tick.elapsed() >= self.tick_interval {
            self.last_tick = Instant::now();
            self.node.tick();
        }
        let out = self.node.process_ready()?;
        for msg in out.messages {
            // Best-effort TCP delivery; Raft retries on heartbeat/append timeouts.
            let _ = self.transport.send(&msg);
        }
        if let Some(err) = out.snapshot_export_error {
            return Err(err);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use bytes::Bytes;
    use lsm_raft_core::mvcc::{IsolationLevel, TxnCommitPayload};
    use lsm_raft_core::raft::RaftCommand;
    use crate::std_env::StdClock;
    use lsm_raft_core::env::Clock;

    #[test]
    fn real_tcp_three_node_cluster_elects_and_replicates() {
        let base = std::env::temp_dir().join(format!("lsm-raft-tcp-test-{}", StdClock.now_ms()));
        let _ = fs::remove_dir_all(&base);

        // Bind ephemeral localhost ports first so each node knows all peer addresses.
        let mut listeners = Vec::new();
        let mut peers = BTreeMap::new();
        for id in 1..=3u64 {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            peers.insert(id, l.local_addr().unwrap());
            listeners.push((id, l.local_addr().unwrap()));
        }
        drop(listeners);

        let all_ids = vec![1, 2, 3];
        let mut drivers = Vec::new();
        for id in 1..=3u64 {
            let mut rcfg = RaftConfig::for_sim(id, all_ids.clone());
            rcfg.election_timeout_min = 8 + id * 3;
            rcfg.election_timeout_max = 14 + id * 3;
            let addr = peers[&id];
            let dir = base.join(format!("node-{id}"));
            let mut lsm_opts = LsmOptions::for_sim();
            lsm_opts.sync_on_write = false;
            drivers.push(
                RealNodeDriver::open(dir, addr, peers.clone(), rcfg, lsm_opts, 1000 + id).unwrap(),
            );
        }

        let start = Instant::now();
        let mut leader_idx = None;
        while start.elapsed() < Duration::from_secs(4) {
            for (i, d) in drivers.iter_mut().enumerate() {
                d.poll_once().unwrap();
                if d.node.is_leader() && leader_idx.is_none() {
                    leader_idx = Some(i);
                }
            }
            if leader_idx.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let li = leader_idx.expect("3-node real TCP cluster must elect a leader");

        let mut ws = BTreeMap::new();
        ws.insert(Bytes::from("tcp_key"), Some(Bytes::from("tcp_val")));
        drivers[li]
            .node
            .propose(RaftCommand::TxnCommit(TxnCommitPayload {
                client_id: 1,
                seq_id: 1,
                read_ts: 0,
                isolation: IsolationLevel::SnapshotIsolation,
                read_set_keys: vec![],
                read_set_ranges: vec![],
                write_set: ws,
            }))
            .unwrap();

        let repl_start = Instant::now();
        let mut replicated = 0;
        while repl_start.elapsed() < Duration::from_secs(4) {
            replicated = 0;
            for d in &mut drivers {
                d.poll_once().unwrap();
                if d.node.get_at(b"tcp_key", u64::MAX).unwrap() == Some(Bytes::from("tcp_val")) {
                    replicated += 1;
                }
            }
            if replicated == 3 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(replicated, 3, "entry must replicate to all 3 real TCP nodes");

        drop(drivers);
        let _ = fs::remove_dir_all(&base);
    }
}
