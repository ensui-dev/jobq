//! Used only when the daemon can't be reached: a simple lock-file queue with `min_jobs` places,
//! so a stopped or crashed service never blocks anyone's work. Jobs still get their memory cap.

use crate::client::RunOpts;
use crate::config::{self, Config};
use std::fs;
use std::os::unix::io::AsRawFd;
use std::os::unix::process::ExitStatusExt;
use std::process::Command;
use std::time::Duration;

pub fn run(cfg: &Config, opts: &RunOpts, argv: &[String]) -> i32 {
    let dir = config::runtime_dir().join("fallback");
    let _ = fs::create_dir_all(&dir);
    let places = cfg.min_jobs.max(1);
    let mut said = false;
    let lock = loop {
        let mut got = None;
        for i in 1..=places {
            let Ok(f) = fs::OpenOptions::new().create(true).truncate(false).write(true).open(dir.join(format!("slot{i}"))) else { continue };
            if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                got = Some(f);
                break;
            }
        }
        if let Some(f) = got {
            break f;
        }
        if !said {
            eprintln!("[job] the queue service is not running; waiting for one of {places} fallback places");
            said = true;
        }
        std::thread::sleep(Duration::from_secs(3));
    };
    if !said {
        eprintln!("[job] the queue service is not running; running in fallback mode ({places} at a time)");
    }
    let cap = opts.mem.unwrap_or_else(|| config::parse_size_mb(&cfg.job_memory_max).unwrap_or(6144));
    let status = Command::new("systemd-run")
        .args(["--user", "--scope", "--quiet", "--collect"])
        .arg(format!("--slice={}", cfg.slice))
        .args(["-p", &format!("MemoryMax={cap}M"), "-p", "MemorySwapMax=0", "-p", &format!("CPUWeight={}", cfg.cpu_weight)])
        .arg("--")
        .args(argv)
        .env("JOBQ_JOB", "fallback")
        .status();
    drop(lock);
    match status {
        Ok(st) => st.code().unwrap_or_else(|| 128 + st.signal().unwrap_or(0)),
        Err(e) => {
            eprintln!("[job] cannot start systemd-run: {e}");
            127
        }
    }
}
