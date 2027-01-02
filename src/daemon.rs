//! `jobq daemon`: holds the queue, decides admissions, watches running jobs.
//!
//! Threads: one accepts connections, one reader per connection, one ticks every second, one waits
//! for kernel memory-pressure events. They all feed a channel; the main loop owns all state.

use crate::config::{self, Config, Sizes};
use crate::history::{self, Entry, History};
use crate::jobserver::{self, Jobserver};
use crate::policy::{self, Action, FreezeParams, Kind, Params, QueueView, RunView, Snapshot, WatchState};
use crate::proto::{self, Submit, ToClient, ToDaemon};
use crate::sys;
use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

enum Event {
    Accept(u64, UnixStream),
    Msg(u64, Box<ToDaemon>),
    Closed(u64),
    Tick,
}

struct Waiting {
    id: u64,
    conn: u64,
    sub: Submit,
    key: String,
    need_mb: u64,
    need_from: String,
    pool: Option<usize>,
    last_reason: String,
    last_sent: f64,
}

struct Running {
    id: u64,
    conn: Option<u64>,
    sub: Submit,
    key: String,
    need_mb: u64,
    cap_mb: u64,
    peak_mb: u64,
    held_mb: u64,
    unit: String,
    cg: PathBuf,
    start: f64,
    pool: Option<usize>,
    frozen_since: Option<f64>,
    seen_cg: bool,
    killed_by_us: bool,
}

struct Daemon {
    cfg: Config,
    sz: Sizes,
    cfg_error: Option<String>,
    slice_cg: PathBuf,
    inter_cg: PathBuf,
    queue: Vec<Waiting>,
    running: Vec<Running>,
    conns: HashMap<u64, UnixStream>,
    next_id: u64,
    tag: String,
    last_admit: f64,
    watch: WatchState,
    hist: History,
    log: Logger,
    js: Option<Jobserver>,
    js_dirty: bool,
    idle_since: Option<Instant>,
    head_reason: String,
}

pub fn run() -> i32 {
    let (cfg, cfg_error) = Config::load();
    let sz = cfg.sizes().expect("defaults and loaded config are validated");
    let rt = config::runtime_dir();
    if let Err(e) = config::private_dir(&rt) {
        eprintln!("jobq: cannot create {}: {e}", rt.display());
        return 1;
    }
    // One daemon per user.
    let lock = match fs::OpenOptions::new().create(true).truncate(false).write(true).open(rt.join("daemon.lock")) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("jobq: {e}");
            return 1;
        }
    };
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        eprintln!("jobq: another jobq daemon is already running");
        return 1;
    }
    let sock = config::socket_path();
    let _ = fs::remove_file(&sock);
    let old = unsafe { libc::umask(0o077) };
    let listener = match UnixListener::bind(&sock) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("jobq: cannot listen on {}: {e}", sock.display());
            return 1;
        }
    };
    unsafe { libc::umask(old) };

    let state = config::state_dir();
    // Its files hold commands and folder names.
    if let Err(e) = config::private_dir(&state) {
        eprintln!("jobq: cannot make {} private: {e}", state.display());
    }
    let mgr = sys::user_manager_cgroup();
    let mut d = Daemon {
        slice_cg: mgr.join(sys::slice_rel_path(&cfg.slice)),
        inter_cg: mgr.join(&cfg.interactive_cgroup),
        sz,
        cfg_error,
        queue: vec![],
        running: vec![],
        conns: HashMap::new(),
        next_id: 1,
        tag: format!("{:x}", sys::now_unix() as u64 % 0xffffff),
        last_admit: 0.0,
        watch: WatchState::default(),
        hist: History::load(state.join("history.tsv")),
        log: Logger { path: state.join("decisions.log"), max: cfg.log_max_bytes },
        js: None,
        js_dirty: false,
        idle_since: None,
        head_reason: String::new(),
        cfg,
    };
    if d.cfg.jobserver.enabled {
        let n = if d.cfg.jobserver.tokens == 0 { sys::nproc().saturating_sub(2).max(1) } else { d.cfg.jobserver.tokens };
        match Jobserver::create(&rt, n) {
            Ok(js) => d.js = Some(js),
            Err(e) => d.log.write(&format!("jobserver disabled: {e}")),
        }
    }
    if let Some(e) = &d.cfg_error {
        d.log.write(&format!("config error: {e}"));
        eprintln!("jobq: config error: {e}");
    }
    d.adopt_orphans();
    d.log.write(&format!("daemon started (slice {}, {}..{} jobs)", d.cfg.slice, d.cfg.min_jobs, d.cfg.max_jobs));

    let stop = Arc::new(AtomicBool::new(false));
    for sig in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT, signal_hook::consts::SIGHUP] {
        let _ = signal_hook::flag::register(sig, Arc::clone(&stop));
    }
    let (tx, rx) = channel::<Event>();
    spawn_acceptor(listener, tx.clone());
    {
        let tx = tx.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_secs(1));
            if tx.send(Event::Tick).is_err() {
                break;
            }
        });
    }
    spawn_psi_trigger(tx.clone());

    while !stop.load(Ordering::Relaxed) {
        let ev = match rx.recv_timeout(Duration::from_secs(2)) {
            Ok(e) => e,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(_) => break,
        };
        match ev {
            Event::Accept(id, s) => {
                let _ = s.set_write_timeout(Some(Duration::from_secs(2)));
                d.conns.insert(id, s);
            }
            Event::Msg(id, m) => d.on_msg(id, *m),
            Event::Closed(id) => d.on_closed(id),
            Event::Tick => d.tick(),
        }
    }
    // Never leave jobs paused when the daemon goes away.
    let ids: Vec<u64> = d.running.iter().filter(|r| r.frozen_since.is_some()).map(|r| r.id).collect();
    for id in ids {
        d.thaw(id, "the queue service is stopping");
    }
    d.log.write("daemon stopped");
    let _ = fs::remove_file(&sock);
    0
}

fn spawn_acceptor(listener: UnixListener, tx: Sender<Event>) {
    std::thread::spawn(move || {
        let mut next = 1u64;
        for s in listener.incoming() {
            let Ok(s) = s else { continue };
            let id = next;
            next += 1;
            let Ok(reader) = s.try_clone() else { continue };
            if tx.send(Event::Accept(id, s)).is_err() {
                break;
            }
            let tx = tx.clone();
            std::thread::spawn(move || {
                let r = BufReader::new(reader);
                for line in r.lines() {
                    let Ok(line) = line else { break };
                    if line.len() > 1 << 20 {
                        break;
                    }
                    match serde_json::from_str::<ToDaemon>(&line) {
                        Ok(m) => {
                            if tx.send(Event::Msg(id, Box::new(m))).is_err() {
                                return;
                            }
                        }
                        Err(_) => break,
                    }
                }
                let _ = tx.send(Event::Closed(id));
            });
        }
    });
}

/// Wake the main loop as soon as memory stalls >= 150 ms within 2 s (kernel PSI trigger).
/// The 1 s tick still runs if triggers aren't available.
fn spawn_psi_trigger(tx: Sender<Event>) {
    std::thread::spawn(move || {
        let Ok(f) = fs::OpenOptions::new().read(true).write(true).open("/proc/pressure/memory") else { return };
        if (&f).write_all(b"some 150000 2000000\0").is_err() {
            return;
        }
        let mut last = Instant::now() - Duration::from_secs(1);
        loop {
            let mut pfd = libc::pollfd { fd: f.as_raw_fd(), events: libc::POLLPRI, revents: 0 };
            let r = unsafe { libc::poll(&mut pfd, 1, -1) };
            if r < 0 {
                if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return;
            }
            if pfd.revents & libc::POLLERR != 0 {
                return;
            }
            if pfd.revents & libc::POLLPRI != 0 && last.elapsed() >= Duration::from_millis(500) {
                last = Instant::now();
                if tx.send(Event::Tick).is_err() {
                    return;
                }
            }
        }
    });
}

/// Run a short systemctl command with a time limit, so a busy systemd can't stall the queue.
fn systemctl(args: &[&str]) -> bool {
    let Ok(mut c) = Command::new("systemctl").arg("--user").args(args).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn() else {
        return false;
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match c.try_wait() {
            Ok(Some(st)) => return st.success(),
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            _ => {
                let _ = c.kill();
                let _ = c.wait();
                return false;
            }
        }
    }
}

impl Daemon {
    fn params(&self) -> Params {
        Params {
            min_jobs: self.cfg.min_jobs,
            max_jobs: self.cfg.max_jobs,
            reserve_mb: self.sz.reserve,
            min_available_mb: self.sz.min_available,
            max_low_memory_wait: self.cfg.max_low_memory_wait_secs as f64,
            settle: self.cfg.settle_secs as f64,
            mem_psi_limit: self.cfg.memory_psi_limit,
            cpu_psi_limit: self.cfg.cpu_psi_limit,
            inter_psi_limit: self.cfg.interactive_psi_limit,
            protect_after: self.cfg.backfill_protect_secs as f64,
            session_share: self.cfg.session_share,
            pool_slots: self.cfg.pools.iter().map(|p| p.slots).collect(),
        }
    }

    fn freeze_params(&self) -> FreezeParams {
        let f = &self.cfg.freeze;
        FreezeParams {
            enabled: f.enabled,
            psi: f.memory_psi,
            floor_mb: self.sz.freeze_floor,
            hold: f.hold_secs as f64,
            thaw_psi: f.thaw_memory_psi,
            thaw_mb: self.sz.thaw_available,
            thaw_hold: f.thaw_hold_secs as f64,
            critical_mb: self.sz.critical_available,
            critical_hold: f.critical_hold_secs as f64,
            max_frozen: f.max_frozen,
            cooldown: f.cooldown_secs as f64,
        }
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            avail_mb: sys::mem_available_mb(),
            mem_psi: sys::psi_some_avg10(std::path::Path::new("/proc/pressure/memory")),
            cpu_psi: sys::psi_some_avg10(std::path::Path::new("/proc/pressure/cpu")),
            inter_cpu_psi: sys::psi_some_avg10(&self.inter_cg.join("cpu.pressure")),
            inter_io_psi: sys::psi_some_avg10(&self.inter_cg.join("io.pressure")),
            slice_held_mb: sys::held_mb(&self.slice_cg).unwrap_or(0),
            slice_high_mb: sys::limit_mb(&self.slice_cg.join("memory.high")),
        }
    }

    /// Jobs still running under the older Bash script (lock-file slots).
    fn legacy_views(&self) -> Vec<RunView> {
        let Some(dir) = &self.cfg.legacy_slot_dir else { return vec![] };
        let dir = PathBuf::from(config::expand_home(dir));
        let mut v = vec![];
        for (i, name) in (1..=16).map(|i| format!("slot{i}")).chain(std::iter::once("slot-backend".to_string())).enumerate() {
            if sys::lock_file_busy(&dir.join(&name)) {
                let pool = if name == "slot-backend" && !self.cfg.pools.is_empty() { Some(0) } else { None };
                v.push(RunView {
                    id: 1_000_000 + i as u64,
                    reserve_mb: self.sz.default_need,
                    held_mb: 0,
                    session: format!("legacy:{name}"),
                    pool,
                    frozen: false,
                    no_freeze: true,
                    legacy: true,
                    start: 0.0,
                });
            }
        }
        v
    }

    fn run_views(&self) -> Vec<RunView> {
        let mut v: Vec<RunView> = self
            .running
            .iter()
            .map(|r| RunView {
                id: r.id,
                reserve_mb: r.need_mb.max(r.peak_mb),
                held_mb: r.held_mb,
                session: r.sub.session.clone(),
                pool: r.pool,
                frozen: r.frozen_since.is_some(),
                no_freeze: r.sub.no_freeze,
                legacy: false,
                start: r.start,
            })
            .collect();
        v.extend(self.legacy_views());
        v
    }

    fn send(&mut self, conn: u64, msg: &ToClient) {
        let failed = match self.conns.get_mut(&conn) {
            Some(s) => proto::send(s, msg).is_err(),
            None => false,
        };
        if failed {
            self.on_closed(conn);
        }
    }

    fn pool_for(&self, sub: &Submit) -> Option<usize> {
        if let Some(req) = &sub.pool_request {
            if let Some(i) = self.cfg.pools.iter().position(|p| &p.name == req) {
                return Some(i);
            }
        }
        self.cfg.pools.iter().position(|p| {
            p.cwd.iter().any(|g| sys::glob_match(&config::expand_home(g), &sub.cwd))
                && !p.exclude_cwd.iter().any(|g| sys::glob_match(&config::expand_home(g), &sub.cwd))
        })
    }

    fn on_msg(&mut self, conn: u64, m: ToDaemon) {
        match m {
            ToDaemon::Submit(sub) => {
                let id = self.next_id;
                self.next_id += 1;
                let key = history::key(&sub.cwd, &sub.argv);
                let cap = sub.mem_max_mb.unwrap_or(self.sz.job_memory_max);
                let (need_mb, need_from) = match sub.need_mb {
                    Some(n) => (n, "--need".to_string()),
                    None => match self.hist.estimate(&key, self.cfg.history_runs, self.cfg.history_margin, self.cfg.history_max_age_days, sys::now_unix(), cap) {
                        Some(n) => (n.max(self.sz.min_need), "past runs".to_string()),
                        None => (self.sz.default_need, "default".to_string()),
                    },
                };
                let need_mb = need_mb.min(cap);
                let pool = self.pool_for(&sub);
                self.queue.push(Waiting { id, conn, sub, key, need_mb, need_from, pool, last_reason: String::new(), last_sent: 0.0 });
                self.schedule();
            }
            ToDaemon::Started { pid: _ } => {}
            ToDaemon::Done { rc } => {
                if let Some(i) = self.running.iter().position(|r| r.conn == Some(conn)) {
                    let r = self.running.remove(i);
                    self.finish(r, Some(rc));
                    self.schedule();
                }
            }
            ToDaemon::Adopt { submit, unit, start, need_mb } => {
                let key = history::key(&submit.cwd, &submit.argv);
                let pool = self.pool_for(&submit);
                if let Some(r) = self.running.iter_mut().find(|r| r.unit == unit) {
                    r.conn = Some(conn);
                    r.key = key;
                    r.need_mb = need_mb;
                    r.start = start;
                    r.pool = pool;
                    r.sub = submit;
                } else {
                    let id = self.next_id;
                    self.next_id += 1;
                    let cg = self.slice_cg.join(&unit);
                    let cap = submit.mem_max_mb.unwrap_or(self.sz.job_memory_max);
                    self.running.push(Running {
                        id, conn: Some(conn), sub: submit, key, need_mb, cap_mb: cap, peak_mb: 0, held_mb: 0,
                        unit, cg, start, pool, frozen_since: None, seen_cg: false, killed_by_us: false,
                    });
                }
            }
            ToDaemon::Status => {
                let (text, json) = self.status();
                self.send(conn, &ToClient::Status { text, json });
            }
        }
    }

    fn on_closed(&mut self, conn: u64) {
        self.conns.remove(&conn);
        self.queue.retain(|w| w.conn != conn);
        for r in self.running.iter_mut().filter(|r| r.conn == Some(conn)) {
            // The client is gone; the job itself may still run. Keep it until its cgroup is gone.
            r.conn = None;
        }
    }

    /// Jobs left from a previous daemon: count them, and never leave them paused.
    fn adopt_orphans(&mut self) {
        let Ok(rd) = fs::read_dir(&self.slice_cg) else { return };
        for e in rd.flatten() {
            let unit = e.file_name().to_string_lossy().to_string();
            if !(unit.starts_with("jobq-") && unit.ends_with(".scope")) {
                continue;
            }
            let cg = e.path();
            if fs::read_to_string(cg.join("cgroup.freeze")).map(|s| s.trim() == "1").unwrap_or(false) {
                let ok = systemctl(&["thaw", &unit]);
                self.log.write(&format!("thawed {unit} left paused by a previous daemon (ok={ok})"));
            }
            let id = self.next_id;
            self.next_id += 1;
            let now = sys::now_unix();
            self.running.push(Running {
                id, conn: None,
                sub: Submit { argv: vec!["(from before a restart)".into()], cwd: String::new(), need_mb: None, mem_max_mb: None,
                    session: format!("orphan:{unit}"), session_label: String::new(), pool_request: None,
                    restartable: false, no_freeze: false, no_jobserver: false, enqueued: now, client_pid: 0 },
                key: String::new(), need_mb: self.sz.default_need, cap_mb: self.sz.job_memory_max,
                peak_mb: 0, held_mb: 0, unit, cg, start: now, pool: None, frozen_since: None, seen_cg: true, killed_by_us: false,
            });
        }
    }

    fn tick(&mut self) {
        let now = sys::now_unix();
        // Measure running jobs; drop the ones whose client and cgroup are both gone.
        let mut gone = vec![];
        for (i, r) in self.running.iter_mut().enumerate() {
            if r.cg.is_dir() {
                r.seen_cg = true;
                if let Some(h) = sys::held_mb(&r.cg) {
                    r.held_mb = h;
                    r.peak_mb = r.peak_mb.max(h);
                }
            } else if r.conn.is_none() && (r.seen_cg || now - r.start > 15.0) {
                gone.push(i);
            }
        }
        for i in gone.into_iter().rev() {
            let r = self.running.remove(i);
            self.finish(r, None);
        }

        let snap = self.snapshot();
        let views = self.run_views();
        let fp = self.freeze_params();
        match policy::watchdog(&fp, &snap, &views, &mut self.watch, now) {
            Action::None => {}
            Action::Freeze(id, why) => self.freeze(id, &why),
            Action::Thaw(id, why) => self.thaw(id, &why),
            Action::Kill(id, why) => self.kill(id, &why),
        }

        // Tokens lost by killed build tools come back once nothing runs.
        let busy = !self.running.is_empty() || !self.legacy_views().is_empty();
        if busy {
            self.idle_since = None;
            self.js_dirty = true;
        } else {
            let since = *self.idle_since.get_or_insert_with(Instant::now);
            if self.js_dirty && since.elapsed() >= Duration::from_secs(5) {
                if let Some(js) = self.js.as_mut() {
                    let _ = js.refill();
                }
                self.js_dirty = false;
            }
        }
        self.schedule();
    }

    fn schedule(&mut self) {
        for _ in 0..32 {
            if self.queue.is_empty() {
                return;
            }
            let now = sys::now_unix();
            let snap = self.snapshot();
            let views = self.run_views();
            let qv: Vec<QueueView> = self
                .queue
                .iter()
                .map(|w| QueueView { id: w.id, need_mb: w.need_mb, session: w.sub.session.clone(), pool: w.pool, enqueued: w.sub.enqueued })
                .collect();
            // Settle only behind a job that is still running: once it has ended, its effect on
            // memory is already visible (or gone), so there is nothing to wait for.
            let youngest = self.running.iter().map(|r| r.start).fold(0.0, f64::max);
            let plan = policy::plan(&self.params(), &snap, &views, &qv, now, youngest);
            if let Some((id, kind)) = plan.admit {
                self.admit(id, kind, now);
                continue;
            }
            self.report_waits(plan.reasons, now);
            return;
        }
    }

    fn report_waits(&mut self, reasons: Vec<(u64, String)>, now: f64) {
        let mut order: Vec<u64> = self.queue.iter().map(|w| w.id).collect();
        order.sort_by(|a, b| {
            let wa = self.queue.iter().find(|w| w.id == *a).unwrap();
            let wb = self.queue.iter().find(|w| w.id == *b).unwrap();
            wa.sub.enqueued.total_cmp(&wb.sub.enqueued)
        });
        let mut msgs = vec![];
        for w in self.queue.iter_mut() {
            let reason = reasons.iter().find(|(id, _)| *id == w.id).map(|(_, r)| r.clone()).unwrap_or_else(|| "waiting for a place".into());
            let position = order.iter().position(|id| *id == w.id).unwrap_or(0) + 1;
            if reason != w.last_reason || now - w.last_sent >= 60.0 {
                w.last_reason = reason.clone();
                w.last_sent = now;
                msgs.push((w.conn, ToClient::Queued { reason, position, need_mb: w.need_mb, need_from: w.need_from.clone() }));
            }
        }
        if let Some(head) = order.first() {
            let r = self.queue.iter().find(|w| w.id == *head).map(|w| w.last_reason.clone()).unwrap_or_default();
            // Log when the kind of reason changes, not when only its numbers do.
            let kind: String = r.chars().filter(|c| !c.is_ascii_digit()).collect();
            if kind != self.head_reason {
                self.log.write(&format!("waiting ({} queued): {r}", self.queue.len()));
                self.head_reason = kind;
            }
        }
        for (c, m) in msgs {
            self.send(c, &m);
        }
    }

    fn admit(&mut self, id: u64, kind: Kind, now: f64) {
        let Some(i) = self.queue.iter().position(|w| w.id == id) else { return };
        let w = self.queue.remove(i);
        let unit = format!("jobq-{}-{}.scope", self.tag, w.id);
        let cap = w.sub.mem_max_mb.unwrap_or(self.sz.job_memory_max);
        let high = if self.cfg.soft_limit && w.need_mb < cap {
            Some(w.need_mb + (cap - w.need_mb) * 9 / 10)
        } else {
            None
        };
        let mut env = vec![("JOBQ_JOB".to_string(), unit.clone())];
        if let (Some(js), false) = (&self.js, w.sub.no_jobserver) {
            env.extend(jobserver::env_for(js, &w.sub.argv, None));
        }
        let pool = match kind {
            Kind::Pool(p) => Some(p),
            _ => None,
        };
        let msg = ToClient::Admit {
            id: w.id,
            unit: unit.clone(),
            slice: self.cfg.slice.clone(),
            mem_max_mb: cap,
            mem_high_mb: high,
            cpu_weight: self.cfg.cpu_weight,
            need_mb: w.need_mb,
            env,
        };
        let how = match kind {
            Kind::Pool(p) => format!("pool {}", self.cfg.pools[p].name),
            Kind::Floor => "guaranteed place".into(),
            Kind::Dynamic => "extra place".into(),
        };
        self.log.write(&format!(
            "start #{} ({how}) after {:.0} s, expects {} MB ({}), {}: {}",
            w.id, now - w.sub.enqueued, w.need_mb, w.need_from, w.sub.session, short_cmd(&w.sub)
        ));
        self.last_admit = now;
        self.running.push(Running {
            id: w.id,
            conn: Some(w.conn),
            cg: self.slice_cg.join(&unit),
            unit,
            key: w.key,
            need_mb: w.need_mb,
            cap_mb: cap,
            peak_mb: 0,
            held_mb: 0,
            start: now,
            pool,
            frozen_since: None,
            seen_cg: false,
            killed_by_us: false,
            sub: w.sub,
        });
        self.send(w.conn, &msg);
    }

    fn finish(&mut self, r: Running, rc: Option<i32>) {
        let dur = sys::now_unix() - r.start;
        let cap_hit = !r.killed_by_us && matches!(rc, Some(137) | Some(9)) && r.peak_mb * 10 >= r.cap_mb * 9;
        if !r.key.is_empty() && dur >= 3.0 && r.peak_mb > 0 {
            self.hist.record(&r.key, Entry { peak_mb: r.peak_mb, cap_hit, time: sys::now_unix() }, &short_cmd(&r.sub));
        }
        let rc_s = rc.map(|c| c.to_string()).unwrap_or_else(|| "unknown (client gone)".into());
        self.log.write(&format!(
            "end #{} after {:.0} s, exit {rc_s}, peak {} MB of {} MB expected{}",
            r.id, dur, r.peak_mb, r.need_mb, if cap_hit { ", HIT ITS CAP: next run reserves the cap" } else { "" }
        ));
    }

    fn freeze(&mut self, id: u64, why: &str) {
        let Some(r) = self.running.iter_mut().find(|r| r.id == id) else { return };
        if systemctl(&["freeze", &r.unit]) {
            r.frozen_since = Some(sys::now_unix());
            let (conn, unit) = (r.conn, r.unit.clone());
            self.log.write(&format!("paused #{id} ({unit}): {why}"));
            if let Some(c) = conn {
                self.send(c, &ToClient::Notice { text: format!("paused by the job queue: {why}; it resumes when memory frees up"), requeue: false });
            }
        } else {
            self.log.write(&format!("could not pause #{id}"));
        }
    }

    fn thaw(&mut self, id: u64, why: &str) {
        let Some(r) = self.running.iter_mut().find(|r| r.id == id) else { return };
        let ok = systemctl(&["thaw", &r.unit]);
        let paused_for = r.frozen_since.map(|t| sys::now_unix() - t).unwrap_or(0.0);
        // If thawing failed because the job already ended, the tick will drop it.
        r.frozen_since = None;
        let conn = r.conn;
        self.log.write(&format!("resumed #{id} after {paused_for:.0} s: {why} (ok={ok})"));
        if let Some(c) = conn {
            self.send(c, &ToClient::Notice { text: format!("resumed after {paused_for:.0} s ({why})"), requeue: false });
        }
    }

    fn kill(&mut self, id: u64, why: &str) {
        let Some(r) = self.running.iter_mut().find(|r| r.id == id) else { return };
        r.killed_by_us = true;
        let (unit, conn, requeue) = (r.unit.clone(), r.conn, r.sub.restartable);
        if let Some(c) = conn {
            let text = if requeue {
                format!("stopped by the job queue to protect the machine ({why}); it was marked --restartable, so it will run again")
            } else {
                format!("stopped by the job queue to protect the machine ({why}); run it again later, or with --need if it needs a lot of memory")
            };
            self.send(c, &ToClient::Notice { text, requeue });
        }
        let ok = systemctl(&["kill", "--signal=SIGKILL", &unit]);
        // A frozen job can't die until thawed.
        if self.running.iter().any(|r| r.id == id && r.frozen_since.is_some()) {
            let _ = systemctl(&["thaw", &unit]);
        }
        self.log.write(&format!("killed #{id} ({unit}): {why} (ok={ok})"));
    }

    fn status(&self) -> (String, serde_json::Value) {
        let snap = self.snapshot();
        let now = sys::now_unix();
        let legacy = self.legacy_views();
        let mut t = String::new();
        let shared = self.running.iter().filter(|r| r.pool.is_none()).count() + legacy.iter().filter(|l| l.pool.is_none()).count();
        t += &format!(
            "jobq: {} running ({} always, up to {} when there is room), {} waiting. MemAvailable {} MB, memory stall {:.0}%, CPU stall {:.0}%\n",
            shared, self.cfg.min_jobs, self.cfg.max_jobs, self.queue.len(), snap.avail_mb, snap.mem_psi, snap.cpu_psi
        );
        if let Some(e) = &self.cfg_error {
            t += &format!("CONFIG ERROR: {e}\n");
        }
        let mut runs: Vec<&Running> = self.running.iter().collect();
        runs.sort_by(|a, b| a.start.total_cmp(&b.start));
        for r in runs {
            let place = match r.pool {
                Some(p) => format!("pool {}", self.cfg.pools.get(p).map(|x| x.name.as_str()).unwrap_or("?")),
                None => "shared".into(),
            };
            t += &format!(
                "  #{} {}{}: holds {} MB, peak {} MB, reserved {} MB, running {} ({place}) | {} | {}\n",
                r.id,
                if r.frozen_since.is_some() { "PAUSED " } else { "" },
                r.sub.session_label,
                r.held_mb, r.peak_mb, r.need_mb.max(r.peak_mb),
                dur(now - r.start), r.sub.cwd, short_cmd(&r.sub)
            );
        }
        for l in &legacy {
            t += &format!("  (older job script) {}\n", l.session.trim_start_matches("legacy:"));
        }
        let mut q: Vec<&Waiting> = self.queue.iter().collect();
        q.sort_by(|a, b| a.sub.enqueued.total_cmp(&b.sub.enqueued));
        for w in &q {
            t += &format!(
                "  waiting {} (expects {} MB, {}) {}: {} | {} | {}\n",
                dur(now - w.sub.enqueued), w.need_mb, w.need_from, w.sub.session_label, w.last_reason, w.sub.cwd, short_cmd(&w.sub)
            );
        }
        if let Some(js) = &self.js {
            t += &format!("jobserver: {} of {} build tokens free ({})\n", js.available().unwrap_or(0), js.tokens, js.path.display());
        }
        let json = serde_json::json!({
            "mem_available_mb": snap.avail_mb, "memory_psi": snap.mem_psi, "cpu_psi": snap.cpu_psi,
            "min_jobs": self.cfg.min_jobs, "max_jobs": self.cfg.max_jobs, "config_error": self.cfg_error,
            "running": self.running.iter().map(|r| serde_json::json!({
                "id": r.id, "unit": r.unit, "session": r.sub.session, "cwd": r.sub.cwd, "argv": r.sub.argv,
                "held_mb": r.held_mb, "peak_mb": r.peak_mb, "need_mb": r.need_mb, "paused": r.frozen_since.is_some(),
                "seconds": now - r.start, "pool": r.pool.and_then(|p| self.cfg.pools.get(p).map(|x| x.name.clone())),
            })).collect::<Vec<_>>(),
            "legacy_running": legacy.len(),
            "waiting": q.iter().map(|w| serde_json::json!({
                "id": w.id, "session": w.sub.session, "cwd": w.sub.cwd, "argv": w.sub.argv, "need_mb": w.need_mb,
                "need_from": w.need_from, "seconds": now - w.sub.enqueued, "reason": w.last_reason,
            })).collect::<Vec<_>>(),
        });
        (t, json)
    }
}

fn dur(s: f64) -> String {
    let s = s.max(0.0) as u64;
    if s < 90 {
        format!("{s} s")
    } else if s < 5400 {
        format!("{} min", s / 60)
    } else {
        format!("{} h {} min", s / 3600, (s % 3600) / 60)
    }
}

fn short_cmd(s: &Submit) -> String {
    let c = s.argv.join(" ");
    if c.chars().count() > 120 {
        format!("{}…", c.chars().take(120).collect::<String>())
    } else {
        c
    }
}

struct Logger {
    path: PathBuf,
    max: u64,
}

impl Logger {
    fn write(&self, line: &str) {
        if fs::metadata(&self.path).map(|m| m.len() > self.max).unwrap_or(false) {
            let _ = fs::rename(&self.path, self.path.with_extension("log.1"));
        }
        if let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(&self.path) {
            let _ = writeln!(f, "{} {line}", local_time());
        }
    }
}

fn local_time() -> String {
    let t = sys::now_unix() as libc::time_t;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe { libc::localtime_r(&t, &mut tm) };
    format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02}", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec)
}
