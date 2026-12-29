//! `job -- <command>`: ask the daemon for a place, then run the command ourselves (so stdin,
//! stdout, the terminal, signals and the exit code behave as if it ran directly).

use crate::config::{self, Config};
use crate::proto::{self, Submit, ToClient, ToDaemon};
use crate::sys;
use std::io::{BufRead, BufReader};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Default, Clone)]
pub struct RunOpts {
    pub mem: Option<u64>,
    pub need: Option<u64>,
    pub restartable: bool,
    pub no_freeze: bool,
    pub no_jobserver: bool,
}

/// A --restartable job stopped for low memory runs again at most this often...
const MAX_RESTARTS: u32 = 3;
/// ...and waits this long first, so memory can recover.
const RESTART_DELAY_SECS: u64 = 5;

fn say(msg: &str) {
    eprintln!("[job] {msg}");
}

fn connect() -> Option<UnixStream> {
    let s = UnixStream::connect(config::socket_path()).ok()?;
    let _ = s.set_write_timeout(Some(Duration::from_secs(5)));
    Some(s)
}

/// Connect, starting the user service once if it isn't running.
fn connect_or_start() -> Option<UnixStream> {
    if let Some(s) = connect() {
        return Some(s);
    }
    let started = Command::new("systemctl")
        .args(["--user", "start", "--no-block", "jobq.service"])
        .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !started {
        return None;
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(200));
        if let Some(s) = connect() {
            return Some(s);
        }
    }
    None
}

/// The job's session for fair share: the nearest ancestor named in `session_ancestors`,
/// else the Unix session. Returns (id, label).
fn session(cfg: &Config) -> (String, String) {
    let mut pid = std::process::id();
    for _ in 0..64 {
        let Some((ppid, name)) = sys::proc_parent_and_name(pid) else { break };
        if pid != std::process::id() && cfg.session_ancestors.iter().any(|a| a == &name) {
            let cwd = sys::proc_cwd(pid).unwrap_or_default();
            let home = config::home().display().to_string();
            let cwd = cwd.strip_prefix(&home).map(|r| format!("~{r}")).unwrap_or(cwd);
            return (format!("{name}:{pid}"), format!("{name} {pid} in {cwd}"));
        }
        if ppid <= 1 {
            break;
        }
        pid = ppid;
    }
    let sid = unsafe { libc::getsid(0) };
    (format!("sid:{sid}"), format!("session {sid}"))
}

pub fn run(opts: RunOpts, argv: Vec<String>) -> i32 {
    // Inside another job: run directly, inside that job's limits. Queueing here could deadlock
    // (the parent holds a place while its child waits for one).
    if std::env::var_os("JOBQ_JOB").is_some() {
        let err = Command::new(&argv[0]).args(&argv[1..]).exec();
        say(&format!("cannot run {}: {err}", argv[0]));
        return 127;
    }
    let (cfg, _) = Config::load();
    let (sess, label) = session(&cfg);
    let cwd = std::env::current_dir().map(|p| p.display().to_string()).unwrap_or_default();
    let sub = Submit {
        argv: argv.clone(),
        cwd,
        need_mb: opts.need,
        mem_max_mb: opts.mem,
        session: sess,
        session_label: label,
        pool_request: std::env::var("JOB_POOL").ok().filter(|s| !s.is_empty()),
        restartable: opts.restartable,
        no_freeze: opts.no_freeze,
        no_jobserver: opts.no_jobserver,
        enqueued: sys::now_unix(),
        client_pid: std::process::id(),
    };
    let mut restarts = 0u32;
    loop {
        let Some(stream) = connect_or_start() else {
            return crate::fallback::run(&cfg, &opts, &argv);
        };
        match wait_for_place(stream, &sub) {
            Waited::Admitted(stream, admit) => {
                let (rc, requeue) = run_admitted(stream, &sub, admit);
                if requeue && rc == 137 {
                    if restarts >= MAX_RESTARTS {
                        say(&format!("not running it again: it was already stopped {MAX_RESTARTS} times for low memory"));
                        return rc;
                    }
                    restarts += 1;
                    say(&format!("running it again in {RESTART_DELAY_SECS} s (it was marked --restartable; restart {restarts} of {MAX_RESTARTS})"));
                    std::thread::sleep(Duration::from_secs(RESTART_DELAY_SECS));
                    continue;
                }
                return rc;
            }
            Waited::Lost => {
                // The daemon went away while we waited: reconnect and keep our place.
                std::thread::sleep(Duration::from_millis(500));
                continue;
            }
        }
    }
}

enum Waited {
    Admitted(UnixStream, ToClient),
    Lost,
}

fn wait_for_place(stream: UnixStream, sub: &Submit) -> Waited {
    let mut w = match stream.try_clone() {
        Ok(w) => w,
        Err(_) => return Waited::Lost,
    };
    if proto::send(&mut w, &ToDaemon::Submit(sub.clone())).is_err() {
        return Waited::Lost;
    }
    let mut r = BufReader::new(stream);
    let mut line = String::new();
    let mut said_at: Option<Instant> = None;
    let mut last_reason = String::new();
    let mut queued = false;
    loop {
        line.clear();
        match r.read_line(&mut line) {
            Ok(0) | Err(_) => return Waited::Lost,
            Ok(_) => {}
        }
        let Ok(msg) = serde_json::from_str::<ToClient>(&line) else { return Waited::Lost };
        match msg {
            ToClient::Queued { reason, position, need_mb, need_from } => {
                queued = true;
                let due = said_at.map(|t| t.elapsed() >= Duration::from_secs(60)).unwrap_or(true);
                if due || (reason != last_reason && said_at.map(|t| t.elapsed() >= Duration::from_secs(10)).unwrap_or(true)) {
                    say(&format!("queued #{position} (expects {need_mb} MB, from {need_from}): {reason} (see: job --status)"));
                    said_at = Some(Instant::now());
                    last_reason = reason;
                }
            }
            a @ ToClient::Admit { .. } => {
                if queued {
                    say(&format!("starting after {:.0} s in the queue", sys::now_unix() - sub.enqueued));
                }
                return Waited::Admitted(r.into_inner(), a);
            }
            ToClient::Notice { text, .. } => say(&text),
            ToClient::Error { text } => say(&text),
            ToClient::Status { .. } => {}
        }
    }
}

/// Is our process group the terminal's foreground group? Then Ctrl-C already reaches the child.
fn in_foreground() -> bool {
    let fd = std::io::stdin().as_raw_fd();
    let fg = unsafe { libc::tcgetpgrp(fd) };
    fg > 0 && fg == unsafe { libc::getpgrp() }
}

fn run_admitted(stream: UnixStream, sub: &Submit, admit: ToClient) -> (i32, bool) {
    let ToClient::Admit { unit, slice, mem_max_mb, mem_high_mb, cpu_weight, need_mb, env, .. } = admit else {
        return (1, false);
    };
    let start = sys::now_unix();
    let mut cmd = Command::new("systemd-run");
    cmd.args(["--user", "--scope", "--quiet", "--collect"])
        .arg(format!("--slice={slice}"))
        .arg(format!("--unit={unit}"))
        .args(["-p", &format!("MemoryMax={mem_max_mb}M"), "-p", "MemorySwapMax=0", "-p", &format!("CPUWeight={cpu_weight}")]);
    if let Some(h) = mem_high_mb {
        cmd.args(["-p", &format!("MemoryHigh={h}M")]);
    }
    cmd.arg("--").args(&sub.argv);
    // CARGO_BUILD_JOBS is an explicit cargo limit; cargo would ignore it under a jobserver.
    let own_cargo_limit = std::env::var_os("CARGO_BUILD_JOBS").is_some();
    for (k, v) in &env {
        if own_cargo_limit && k == "CARGO_MAKEFLAGS" {
            continue;
        }
        cmd.env(k, v);
    }
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            say(&format!("cannot start systemd-run: {e}"));
            let mut w = stream;
            let _ = proto::send(&mut w, &ToDaemon::Done { rc: 127 });
            return (127, false);
        }
    };
    let child_pid = Arc::new(AtomicU32::new(child.id()));
    let writer = Arc::new(Mutex::new(stream.try_clone().ok()));
    if let Some(w) = writer.lock().unwrap().as_mut() {
        let _ = proto::send(w, &ToDaemon::Started { pid: child.id() });
    }

    // Forward termination signals to the job.
    let fg = in_foreground();
    {
        let pid = Arc::clone(&child_pid);
        let mut sigs = vec![signal_hook::consts::SIGTERM, signal_hook::consts::SIGHUP, signal_hook::consts::SIGQUIT];
        sigs.push(signal_hook::consts::SIGINT);
        if let Ok(mut signals) = signal_hook::iterator::Signals::new(&sigs) {
            std::thread::spawn(move || {
                for s in signals.forever() {
                    if s == signal_hook::consts::SIGINT && fg {
                        continue; // the terminal already sent it to the job
                    }
                    let p = pid.load(Ordering::Relaxed);
                    if p > 0 {
                        unsafe { libc::kill(p as i32, s) };
                    }
                }
            });
        }
    }

    // Listen for notices; if the daemon restarts, reconnect and tell it about this job.
    let requeue = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    {
        let writer = Arc::clone(&writer);
        let requeue = Arc::clone(&requeue);
        let done = Arc::clone(&done);
        let sub = sub.clone();
        let unit = unit.clone();
        std::thread::spawn(move || {
            let mut reader = Some(BufReader::new(stream));
            loop {
                if let Some(r) = reader.as_mut() {
                    let mut line = String::new();
                    match r.read_line(&mut line) {
                        Ok(n) if n > 0 => {
                            if let Ok(ToClient::Notice { text, requeue: rq }) = serde_json::from_str::<ToClient>(&line) {
                                say(&text);
                                if rq {
                                    requeue.store(true, Ordering::Relaxed);
                                }
                            }
                            continue;
                        }
                        _ => {
                            reader = None;
                            *writer.lock().unwrap() = None;
                        }
                    }
                }
                if done.load(Ordering::Relaxed) {
                    return;
                }
                std::thread::sleep(Duration::from_secs(2));
                if let Some(s) = connect() {
                    let mut w = match s.try_clone() {
                        Ok(w) => w,
                        Err(_) => continue,
                    };
                    let adopt = ToDaemon::Adopt { submit: sub.clone(), unit: unit.clone(), start, need_mb };
                    if proto::send(&mut w, &adopt).is_ok() {
                        *writer.lock().unwrap() = Some(w);
                        reader = Some(BufReader::new(s));
                    }
                }
            }
        });
    }

    let status = child.wait();
    child_pid.store(0, Ordering::Relaxed);
    done.store(true, Ordering::Relaxed);
    let rc = match status {
        Ok(st) => st.code().unwrap_or_else(|| 128 + st.signal().unwrap_or(0)),
        Err(_) => 1,
    };
    if let Some(w) = writer.lock().unwrap().as_mut() {
        let _ = proto::send(w, &ToDaemon::Done { rc });
    }
    if rc == 137 && !requeue.load(Ordering::Relaxed) {
        say(&format!(
            "killed (exit 137): most likely it hit its {mem_max_mb} MB memory cap. A job needing more than that is usually a leak or an over-parallel build; investigate before raising it with --mem."
        ));
    }
    (rc, requeue.load(Ordering::Relaxed))
}

pub fn status(json: bool) -> i32 {
    let Some(mut s) = connect() else {
        println!("jobq: the queue service is not running, so jobs run in fallback mode ({} at a time).", Config::load().0.min_jobs);
        println!("Start it with: systemctl --user start jobq.service");
        return 1;
    };
    if proto::send(&mut s, &ToDaemon::Status).is_err() {
        println!("jobq: the queue service did not answer");
        return 1;
    }
    let mut r = BufReader::new(s);
    let mut line = String::new();
    if r.read_line(&mut line).unwrap_or(0) == 0 {
        println!("jobq: the queue service did not answer");
        return 1;
    }
    match serde_json::from_str::<ToClient>(&line) {
        Ok(ToClient::Status { text, json: j }) => {
            if json {
                println!("{}", serde_json::to_string_pretty(&j).unwrap_or_default());
            } else {
                print!("{text}");
            }
            0
        }
        _ => {
            println!("jobq: unexpected answer from the queue service");
            1
        }
    }
}
