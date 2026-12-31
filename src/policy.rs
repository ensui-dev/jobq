//! Admission and watchdog decisions. Pure functions over a snapshot of the machine and the jobs,
//! so every rule can be unit-tested without touching the system.

#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub avail_mb: u64,
    pub mem_psi: f64,
    pub cpu_psi: f64,
    pub inter_cpu_psi: f64,
    pub inter_io_psi: f64,
    /// Memory held (anon + shmem) by the jobs' slice.
    pub slice_held_mb: u64,
    /// The jobs' slice MemoryHigh, if set.
    pub slice_high_mb: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct RunView {
    pub id: u64,
    /// What the job may grow to: max(expected peak, observed peak).
    pub reserve_mb: u64,
    pub held_mb: u64,
    pub session: String,
    pub pool: Option<usize>,
    pub frozen: bool,
    pub no_freeze: bool,
    /// Started by the older Bash script: counted, never frozen or killed.
    pub legacy: bool,
    pub start: f64,
}

#[derive(Debug, Clone)]
pub struct QueueView {
    pub id: u64,
    pub need_mb: u64,
    pub session: String,
    /// Pool the job may use (it can also use a shared place).
    pub pool: Option<usize>,
    pub enqueued: f64,
}

#[derive(Debug, Clone)]
pub struct Params {
    pub min_jobs: usize,
    pub max_jobs: usize,
    pub reserve_mb: u64,
    pub min_available_mb: u64,
    pub max_low_memory_wait: f64,
    pub settle: f64,
    pub mem_psi_limit: f64,
    pub cpu_psi_limit: f64,
    pub inter_psi_limit: f64,
    pub protect_after: f64,
    pub session_share: f64,
    pub pool_slots: Vec<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A reserved pool place.
    Pool(usize),
    /// One of the `min_jobs` guaranteed places.
    Floor,
    /// An extra place, granted because there is room.
    Dynamic,
}

#[derive(Debug, Default)]
pub struct Plan {
    pub admit: Option<(u64, Kind)>,
    /// Why each job that is not admitted is waiting.
    pub reasons: Vec<(u64, String)>,
}

fn mins(secs: f64) -> String {
    if secs < 90.0 {
        format!("{secs:.0} s")
    } else {
        format!("{:.0} min", secs / 60.0)
    }
}

/// Memory the running jobs may still grow into.
pub fn growth_mb(running: &[RunView]) -> u64 {
    running.iter().map(|r| r.reserve_mb.saturating_sub(r.held_mb)).sum()
}

/// Decide the next job to start, if any. Call again after applying an admission.
pub fn plan(p: &Params, s: &Snapshot, running: &[RunView], queue: &[QueueView], now: f64, last_admit: f64) -> Plan {
    let mut out = Plan::default();
    if queue.is_empty() {
        return out;
    }
    let mut by_age: Vec<&QueueView> = queue.iter().collect();
    by_age.sort_by(|a, b| a.enqueued.total_cmp(&b.enqueued).then(a.id.cmp(&b.id)));

    // 1. Reserved pool places: in arrival order, only the floor memory check applies.
    for q in &by_age {
        if let Some(pi) = q.pool {
            let used = running.iter().filter(|r| r.pool == Some(pi)).count();
            if used < p.pool_slots.get(pi).copied().unwrap_or(0) && s.avail_mb >= p.min_available_mb {
                out.admit = Some((q.id, Kind::Pool(pi)));
                return out;
            }
        }
    }

    // 2. Shared places.
    let shared: Vec<&RunView> = running.iter().filter(|r| r.pool.is_none()).collect();
    let n_shared = shared.len();
    let per_session = |sess: &str| shared.iter().filter(|r| r.session == sess).count();
    let share_cap = ((p.max_jobs as f64) * p.session_share).ceil().max(1.0) as usize;
    let growth = growth_mb(running);

    // Fair order: sessions running fewer jobs first, then arrival.
    let mut order = by_age.clone();
    order.sort_by(|a, b| {
        per_session(&a.session)
            .cmp(&per_session(&b.session))
            .then(a.enqueued.total_cmp(&b.enqueued))
            .then(a.id.cmp(&b.id))
    });

    // A session at its fair share waits while other sessions have jobs queued.
    let capped = |q: &QueueView| per_session(&q.session) >= share_cap && queue.iter().any(|x| x.session != q.session);

    // Starvation guard: once the oldest job that may start has waited long enough, nobody may
    // pass it. A capped job is never the protected one: it can't start until its own session's
    // jobs end, so protecting it would stop every other session too.
    let oldest = by_age.iter().copied().find(|q| !capped(q));
    let protected = oldest.filter(|o| now - o.enqueued >= p.protect_after);
    let mut candidates: Vec<&QueueView> = Vec::new();
    for q in &order {
        if capped(q) {
            let mine = per_session(&q.session);
            out.reasons.push((q.id, format!("this session already runs {mine} jobs (fair-share limit {share_cap}); other sessions go first")));
            continue;
        }
        if let Some(o) = protected {
            if q.id != o.id {
                out.reasons.push((q.id, format!("an older job has waited {} and goes first", mins(now - o.enqueued))));
                continue;
            }
        }
        candidates.push(q);
    }
    if candidates.is_empty() {
        return out;
    }

    let all_reason = |out: &mut Plan, cands: &[&QueueView], r: String| {
        for q in cands {
            out.reasons.push((q.id, r.clone()));
        }
    };

    // Guaranteed places.
    if n_shared < p.min_jobs {
        let c = candidates[0];
        if s.avail_mb >= p.min_available_mb || now - c.enqueued >= p.max_low_memory_wait {
            out.admit = Some((c.id, Kind::Floor));
            return out;
        }
        all_reason(&mut out, &candidates, format!("only {} MB available (a job needs at least {} MB free to start)", s.avail_mb, p.min_available_mb));
        return out;
    }

    // Machine-wide gates for an extra place.
    let gate = if n_shared >= p.max_jobs {
        Some(format!("at the ceiling of {} jobs", p.max_jobs))
    } else if running.iter().any(|r| r.frozen) {
        Some("a running job is paused for memory, so no new job starts".to_string())
    } else if s.mem_psi >= p.mem_psi_limit {
        Some(format!("memory is stalling ({:.0}%, limit {:.0}%)", s.mem_psi, p.mem_psi_limit))
    } else if s.inter_cpu_psi >= p.inter_psi_limit {
        Some(format!("terminals and apps are waiting on CPU ({:.0}%, limit {:.0}%)", s.inter_cpu_psi, p.inter_psi_limit))
    } else if s.inter_io_psi >= p.inter_psi_limit {
        Some(format!("terminals and apps are waiting on disk ({:.0}%, limit {:.0}%)", s.inter_io_psi, p.inter_psi_limit))
    } else if s.cpu_psi >= p.cpu_psi_limit {
        Some(format!("CPU is saturated ({:.0}%, limit {:.0}%)", s.cpu_psi, p.cpu_psi_limit))
    } else if now - last_admit < p.settle {
        Some(format!("settling: the last job started {:.0} s ago", now - last_admit))
    } else {
        None
    };
    if let Some(r) = gate {
        all_reason(&mut out, &candidates, r);
        return out;
    }

    // Per job: memory fit. A job that doesn't fit lets smaller ones behind it try (backfill).
    for c in &candidates {
        let left = s.avail_mb as i64 - growth as i64 - c.need_mb as i64;
        if left < p.reserve_mb as i64 {
            out.reasons.push((c.id, format!(
                "memory: {} MB available, running jobs may still grow by {} MB, this job expects {} MB, {} MB must stay free",
                s.avail_mb, growth, c.need_mb, p.reserve_mb)));
            continue;
        }
        if let Some(high) = s.slice_high_mb {
            if s.slice_held_mb + growth + c.need_mb >= high {
                out.reasons.push((c.id, format!(
                    "the jobs' memory group would pass its {high} MB limit ({} MB held, {} MB growth, {} MB for this job)",
                    s.slice_held_mb, growth, c.need_mb)));
                continue;
            }
        }
        out.admit = Some((c.id, Kind::Dynamic));
        out.reasons.retain(|(id, _)| *id != c.id);
        return out;
    }
    out
}

#[derive(Debug, Clone)]
pub struct FreezeParams {
    pub enabled: bool,
    pub psi: f64,
    pub floor_mb: u64,
    pub hold: f64,
    pub thaw_psi: f64,
    pub thaw_mb: u64,
    pub thaw_hold: f64,
    pub critical_mb: u64,
    pub critical_hold: f64,
    pub max_frozen: usize,
    pub cooldown: f64,
}

#[derive(Debug, Default, Clone)]
pub struct WatchState {
    pub pressure_since: Option<f64>,
    pub clear_since: Option<f64>,
    pub critical_since: Option<f64>,
    pub last_action: f64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    None,
    Freeze(u64, String),
    Thaw(u64, String),
    Kill(u64, String),
}

/// React to memory trouble while jobs run: pause the youngest job, resume when clear, and as a
/// last resort kill the youngest. The oldest running job is never paused or killed, so the queue
/// always makes progress.
pub fn watchdog(fp: &FreezeParams, s: &Snapshot, running: &[RunView], st: &mut WatchState, now: f64) -> Action {
    let pressure = s.mem_psi >= fp.psi || s.avail_mb < fp.floor_mb;
    let critical = s.avail_mb < fp.critical_mb;
    let clear = !pressure && s.mem_psi < fp.thaw_psi && s.avail_mb >= fp.thaw_mb;
    st.pressure_since = if pressure { st.pressure_since.or(Some(now)) } else { None };
    st.critical_since = if critical { st.critical_since.or(Some(now)) } else { None };
    st.clear_since = if clear { st.clear_since.or(Some(now)) } else { None };

    let mut ours: Vec<&RunView> = running.iter().filter(|r| !r.legacy).collect();
    ours.sort_by(|a, b| a.start.total_cmp(&b.start).then(a.id.cmp(&b.id)));
    let frozen: Vec<&&RunView> = ours.iter().filter(|r| r.frozen).collect();
    let unfrozen: Vec<&&RunView> = ours.iter().filter(|r| !r.frozen).collect();

    // Never leave only paused jobs: the oldest of them becomes the one that runs.
    if unfrozen.is_empty() {
        if let Some(r) = frozen.first() {
            st.clear_since = None;
            return Action::Thaw(r.id, "no other job is running".into());
        }
        return Action::None;
    }
    if !fp.enabled {
        // Thaw anything left paused if freezing was turned off.
        return frozen.first().map(|r| Action::Thaw(r.id, "freezing is disabled".into())).unwrap_or(Action::None);
    }
    let oldest_id = ours[0].id;
    let cooled = now - st.last_action >= fp.cooldown;

    if let Some(since) = st.critical_since {
        if now - since >= fp.critical_hold && cooled {
            if let Some(v) = ours.iter().rev().find(|r| r.id != oldest_id) {
                st.last_action = now;
                return Action::Kill(v.id, format!("only {} MB of memory was left for {:.0} s", s.avail_mb, now - since));
            }
        }
    }
    if let Some(since) = st.pressure_since {
        if now - since >= fp.hold && cooled && frozen.len() < fp.max_frozen && unfrozen.len() >= 2 {
            if let Some(v) = unfrozen.iter().rev().find(|r| r.id != oldest_id && !r.no_freeze) {
                st.last_action = now;
                return Action::Freeze(v.id, format!(
                    "memory pressure: {:.0}% stall, {} MB available", s.mem_psi, s.avail_mb));
            }
        }
    }
    if let Some(since) = st.clear_since {
        if now - since >= fp.thaw_hold {
            if let Some(r) = frozen.first() {
                st.clear_since = Some(now); // one at a time, then wait again
                return Action::Thaw(r.id, "memory is clear again".into());
            }
        }
    }
    Action::None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> Params {
        Params {
            min_jobs: 2,
            max_jobs: 8,
            reserve_mb: 4096,
            min_available_mb: 2048,
            max_low_memory_wait: 300.0,
            settle: 15.0,
            mem_psi_limit: 5.0,
            cpu_psi_limit: 60.0,
            inter_psi_limit: 20.0,
            protect_after: 600.0,
            session_share: 0.5,
            pool_slots: vec![1],
        }
    }
    fn snap(avail: u64) -> Snapshot {
        Snapshot { avail_mb: avail, ..Default::default() }
    }
    fn run(id: u64, reserve: u64, held: u64, sess: &str) -> RunView {
        RunView { id, reserve_mb: reserve, held_mb: held, session: sess.into(), pool: None, frozen: false, no_freeze: false, legacy: false, start: id as f64 }
    }
    fn q(id: u64, need: u64, sess: &str, t: f64) -> QueueView {
        QueueView { id, need_mb: need, session: sess.into(), pool: None, enqueued: t }
    }

    #[test]
    fn floor_admits_even_when_tight() {
        let p = params();
        let r = plan(&p, &snap(3000), &[], &[q(1, 1536, "a", 0.0)], 100.0, 0.0);
        assert_eq!(r.admit, Some((1, Kind::Floor)));
    }

    #[test]
    fn floor_waits_for_min_available_then_gives_up_waiting() {
        let p = params();
        let r = plan(&p, &snap(1000), &[], &[q(1, 1536, "a", 0.0)], 100.0, 0.0);
        assert_eq!(r.admit, None);
        let r = plan(&p, &snap(1000), &[], &[q(1, 1536, "a", 0.0)], 301.0, 0.0);
        assert_eq!(r.admit, Some((1, Kind::Floor)));
    }

    #[test]
    fn dynamic_needs_room_for_growth_of_running_jobs() {
        let p = params();
        let running = [run(1, 4000, 500, "a"), run(2, 1536, 1500, "b")];
        // 16000 avail - growth 3536 - need 1536 = 10928 >= 4096: admit
        let r = plan(&p, &snap(16000), &running, &[q(3, 1536, "c", 0.0)], 100.0, 0.0);
        assert_eq!(r.admit, Some((3, Kind::Dynamic)));
        // 9000 - 3536 - 1536 = 3928 < 4096: wait, even though 9 GB is free right now
        let r = plan(&p, &snap(9000), &running, &[q(3, 1536, "c", 0.0)], 100.0, 0.0);
        assert_eq!(r.admit, None);
        assert!(r.reasons[0].1.contains("may still grow by 3536"));
    }

    #[test]
    fn backfill_lets_a_small_job_pass_a_big_one() {
        let p = params();
        let running = [run(1, 1000, 1000, "a"), run(2, 1000, 1000, "a")];
        let queue = [q(3, 6000, "b", 0.0), q(4, 500, "c", 1.0)];
        let r = plan(&p, &snap(9000), &running, &queue, 100.0, 0.0);
        assert_eq!(r.admit, Some((4, Kind::Dynamic)));
    }

    #[test]
    fn starvation_guard_stops_backfill_after_protect_time() {
        let p = params();
        let running = [run(1, 1000, 1000, "a"), run(2, 1000, 1000, "a")];
        let queue = [q(3, 6000, "b", 0.0), q(4, 500, "c", 1.0)];
        let r = plan(&p, &snap(9000), &running, &queue, 700.0, 0.0);
        assert_eq!(r.admit, None);
        assert!(r.reasons.iter().any(|(id, m)| *id == 4 && m.contains("older job")));
    }

    #[test]
    fn settle_and_pressure_gates() {
        let p = params();
        let running = [run(1, 1000, 1000, "a"), run(2, 1000, 1000, "b")];
        let queue = [q(3, 500, "c", 0.0)];
        assert_eq!(plan(&p, &snap(20000), &running, &queue, 100.0, 95.0).admit, None);
        let mut s = snap(20000);
        s.mem_psi = 7.0;
        assert_eq!(plan(&p, &s, &running, &queue, 100.0, 0.0).admit, None);
        let mut s = snap(20000);
        s.inter_io_psi = 25.0;
        assert_eq!(plan(&p, &s, &running, &queue, 100.0, 0.0).admit, None);
        assert_eq!(plan(&p, &snap(20000), &running, &queue, 100.0, 0.0).admit, Some((3, Kind::Dynamic)));
    }

    #[test]
    fn ceiling_and_frozen_block_extra_jobs() {
        let mut p = params();
        p.max_jobs = 2;
        let running = [run(1, 100, 100, "a"), run(2, 100, 100, "b")];
        let r = plan(&p, &snap(30000), &running, &[q(3, 100, "c", 0.0)], 100.0, 0.0);
        assert!(r.reasons[0].1.contains("ceiling"));
        let p = params();
        let mut running = running.to_vec();
        running[1].frozen = true;
        assert_eq!(plan(&p, &snap(30000), &running, &[q(3, 100, "c", 0.0)], 100.0, 0.0).admit, None);
    }

    #[test]
    fn fair_share_prefers_sessions_with_fewer_jobs() {
        let p = params();
        let running = [run(1, 100, 100, "a"), run(2, 100, 100, "a")];
        // session a's job arrived first, but a already runs 2 and b runs none
        let queue = [q(3, 100, "a", 0.0), q(4, 100, "b", 5.0)];
        assert_eq!(plan(&p, &snap(30000), &running, &queue, 100.0, 0.0).admit, Some((4, Kind::Dynamic)));
    }

    #[test]
    fn share_cap_only_applies_while_others_wait() {
        let p = params(); // cap = 4
        let running: Vec<RunView> = (1..=4).map(|i| run(i, 100, 100, "a")).collect();
        let r = plan(&p, &snap(30000), &running, &[q(9, 100, "a", 0.0)], 100.0, 0.0);
        assert_eq!(r.admit, Some((9, Kind::Dynamic)));
        let r = plan(&p, &snap(30000), &running, &[q(9, 100, "a", 0.0), q(10, 100000, "b", 1.0)], 100.0, 0.0);
        assert_eq!(r.admit, None, "a is at its share while b waits");
    }

    #[test]
    fn capped_oldest_job_does_not_block_other_sessions() {
        let p = params(); // cap = 4, protect_after = 600
        let running: Vec<RunView> = (1..=4).map(|i| run(i, 100, 100, "a")).collect();
        // a's job is the oldest and past protect_after, but a is at its share
        let queue = [q(9, 100, "a", 0.0), q(10, 100, "b", 50.0), q(11, 100, "c", 60.0)];
        let r = plan(&p, &snap(30000), &running, &queue, 1000.0, 0.0);
        assert_eq!(r.admit, Some((10, Kind::Dynamic)), "b, the oldest job that may start, goes first");
    }

    #[test]
    fn pool_place_is_separate_from_shared_places() {
        let p = params();
        let running: Vec<RunView> = (1..=8).map(|i| run(i, 100, 100, "x")).collect();
        let mut job = q(9, 100, "b", 0.0);
        job.pool = Some(0);
        assert_eq!(plan(&p, &snap(10000), &running, &[job.clone()], 100.0, 0.0).admit, Some((9, Kind::Pool(0))));
        let mut busy = running.clone();
        busy.push(RunView { pool: Some(0), ..run(10, 100, 100, "b") });
        assert_eq!(plan(&p, &snap(10000), &busy, &[job], 100.0, 0.0).admit, None);
    }

    fn fp() -> FreezeParams {
        FreezeParams { enabled: true, psi: 30.0, floor_mb: 2048, hold: 2.0, thaw_psi: 5.0, thaw_mb: 5120, thaw_hold: 10.0, critical_mb: 1024, critical_hold: 5.0, max_frozen: 4, cooldown: 5.0 }
    }

    #[test]
    fn watchdog_freezes_youngest_never_oldest_and_thaws_later() {
        let f = fp();
        let mut st = WatchState::default();
        let mut jobs = vec![run(1, 0, 0, "a"), run(2, 0, 0, "b"), run(3, 0, 0, "c")];
        let mut s = snap(1500);
        assert_eq!(watchdog(&f, &s, &jobs, &mut st, 100.0), Action::None); // pressure starts
        match watchdog(&f, &s, &jobs, &mut st, 102.5) {
            Action::Freeze(3, _) => {}
            a => panic!("{a:?}"),
        }
        jobs[2].frozen = true;
        assert_eq!(watchdog(&f, &s, &jobs, &mut st, 103.0), Action::None); // cooldown
        match watchdog(&f, &s, &jobs, &mut st, 108.0) {
            Action::Freeze(2, _) => {}
            a => panic!("{a:?}"),
        }
        jobs[1].frozen = true;
        // only the oldest is unfrozen now: it is never frozen
        assert_eq!(watchdog(&f, &s, &jobs, &mut st, 120.0), Action::None);
        s = snap(8000);
        assert_eq!(watchdog(&f, &s, &jobs, &mut st, 130.0), Action::None);
        match watchdog(&f, &s, &jobs, &mut st, 140.5) {
            Action::Thaw(2, _) => {}
            a => panic!("{a:?}"),
        }
    }

    #[test]
    fn watchdog_kills_youngest_when_critical() {
        let f = fp();
        let mut st = WatchState::default();
        let jobs = vec![run(1, 0, 0, "a"), run(2, 0, 0, "b")];
        let s = snap(500);
        let _ = watchdog(&f, &s, &jobs, &mut st, 100.0);
        let mut killed = None;
        // a freeze may come first (pressure); the kill follows once the cooldown has passed
        for t in [101.0, 103.0, 106.0, 109.0] {
            if let Action::Kill(id, _) = watchdog(&f, &s, &jobs, &mut st, t) {
                killed = Some(id);
                break;
            }
        }
        assert_eq!(killed, Some(2));
    }

    #[test]
    fn watchdog_thaws_when_only_frozen_jobs_remain() {
        let f = fp();
        let mut st = WatchState::default();
        let mut j = run(5, 0, 0, "a");
        j.frozen = true;
        match watchdog(&f, &snap(1000), &[j], &mut st, 1.0) {
            Action::Thaw(5, _) => {}
            a => panic!("{a:?}"),
        }
    }

    #[test]
    fn watchdog_ignores_legacy_and_no_freeze_jobs() {
        let f = fp();
        let mut st = WatchState::default();
        let mut a = run(1, 0, 0, "a");
        a.legacy = true;
        let b = run(2, 0, 0, "b");
        let mut c = run(3, 0, 0, "c");
        c.no_freeze = true;
        let s = snap(1500);
        let _ = watchdog(&f, &s, &[a.clone(), b.clone(), c.clone()], &mut st, 0.0);
        // b is the oldest of ours, c opted out: nothing to freeze
        assert_eq!(watchdog(&f, &s, &[a, b, c], &mut st, 3.0), Action::None);
    }
}
