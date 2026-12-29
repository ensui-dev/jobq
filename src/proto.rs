//! Messages between `job` (client) and `jobq daemon`: one JSON object per line over a Unix socket.

use serde::{Deserialize, Serialize};
use std::io::{self, Write};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Submit {
    pub argv: Vec<String>,
    pub cwd: String,
    /// --need, in MiB.
    pub need_mb: Option<u64>,
    /// --mem, in MiB.
    pub mem_max_mb: Option<u64>,
    /// Who the job belongs to, for fair share.
    pub session: String,
    pub session_label: String,
    /// JOB_POOL from the environment.
    pub pool_request: Option<String>,
    pub restartable: bool,
    pub no_freeze: bool,
    pub no_jobserver: bool,
    /// When the job first joined the queue (kept on resubmits, so it keeps its place).
    pub enqueued: f64,
    pub client_pid: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToDaemon {
    Submit(Submit),
    Started { pid: u32 },
    Done { rc: i32 },
    /// Sent after the daemon restarted while this job was running.
    Adopt { submit: Submit, unit: String, start: f64, need_mb: u64 },
    Status,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToClient {
    Queued { reason: String, position: usize, need_mb: u64, need_from: String },
    Admit {
        id: u64,
        unit: String,
        slice: String,
        mem_max_mb: u64,
        mem_high_mb: Option<u64>,
        cpu_weight: u32,
        need_mb: u64,
        env: Vec<(String, String)>,
    },
    /// Printed on the job's stderr. `requeue` means the job was killed and should run again.
    Notice { text: String, requeue: bool },
    Status { text: String, json: serde_json::Value },
    Error { text: String },
}

pub fn send<T: Serialize>(w: &mut impl Write, msg: &T) -> io::Result<()> {
    let mut line = serde_json::to_vec(msg).map_err(io::Error::other)?;
    line.push(b'\n');
    w.write_all(&line)?;
    w.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let m = ToDaemon::Done { rc: 3 };
        let s = serde_json::to_string(&m).unwrap();
        assert_eq!(s, r#"{"type":"done","rc":3}"#);
        let back: ToDaemon = serde_json::from_str(&s).unwrap();
        assert!(matches!(back, ToDaemon::Done { rc: 3 }));
    }
}
