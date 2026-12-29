//! Reading the machine: MemAvailable, PSI, cgroup memory, plus small helpers (paths, globs, time).

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_unix() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}

pub fn mem_available_mb() -> u64 {
    fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("MemAvailable:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|kb| kb.parse::<u64>().ok())
        })
        .map(|kb| kb / 1024)
        .unwrap_or(0)
}

/// "some avg10" of a PSI file (/proc/pressure/* or a cgroup's *.pressure); 0 if unreadable.
pub fn psi_some_avg10(path: &Path) -> f64 {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| {
            s.lines().find(|l| l.starts_with("some")).and_then(|l| {
                l.split_whitespace()
                    .find_map(|f| f.strip_prefix("avg10="))
                    .and_then(|v| v.parse::<f64>().ok())
            })
        })
        .unwrap_or(0.0)
}

/// Memory a cgroup really holds: anon + shmem (file cache is reclaimable, so it is left out).
pub fn held_mb(cg: &Path) -> Option<u64> {
    let s = fs::read_to_string(cg.join("memory.stat")).ok()?;
    let mut sum = 0u64;
    for l in s.lines() {
        let mut it = l.split_whitespace();
        match (it.next(), it.next()) {
            (Some("anon"), Some(v)) | (Some("shmem"), Some(v)) => sum += v.parse::<u64>().unwrap_or(0),
            _ => {}
        }
    }
    Some(sum >> 20)
}

/// memory.high / memory.max in MiB; None for "max" or unreadable.
pub fn limit_mb(file: &Path) -> Option<u64> {
    let s = fs::read_to_string(file).ok()?;
    s.trim().parse::<u64>().ok().map(|b| b >> 20)
}

/// cgroup of the systemd user manager: the "user@UID.service" part of our own cgroup path,
/// else the usual location.
pub fn user_manager_cgroup() -> PathBuf {
    let uid = crate::config::uid();
    let own = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let want = format!("user@{uid}.service");
    if let Some(path) = own.lines().find_map(|l| l.strip_prefix("0::")) {
        if let Some(i) = path.find(&want) {
            return PathBuf::from(format!("/sys/fs/cgroup{}", &path[..i + want.len()]));
        }
    }
    PathBuf::from(format!("/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service"))
}

/// Path of a slice below the user manager: "a-b-c.slice" -> a.slice/a-b.slice/a-b-c.slice.
pub fn slice_rel_path(slice: &str) -> PathBuf {
    let base = slice.strip_suffix(".slice").unwrap_or(slice);
    let parts: Vec<&str> = base.split('-').collect();
    let mut p = PathBuf::new();
    for i in 0..parts.len() {
        p.push(format!("{}.slice", parts[..=i].join("-")));
    }
    p
}

/// Shell-style glob with * and ? only; '*' also matches '/' (folder prefixes such as "~/a*/b*").
pub fn glob_match(pat: &str, s: &str) -> bool {
    let p: Vec<char> = pat.chars().collect();
    let t: Vec<char> = s.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star, mut mark) = (None::<usize>, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if let Some(sp) = star {
            pi = sp + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// FNV-1a, 64 bit, as hex: a stable key for the history file.
pub fn fnv_hex(s: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{h:016x}")
}

/// (parent pid, command name) of a process.
pub fn proc_parent_and_name(pid: u32) -> Option<(u32, String)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // "pid (comm) state ppid ..." where comm may contain spaces or ')'
    let open = stat.find('(')?;
    let close = stat.rfind(')')?;
    let name = stat[open + 1..close].to_string();
    let ppid = stat[close + 1..].split_whitespace().nth(1)?.parse().ok()?;
    Some((ppid, name))
}

pub fn proc_cwd(pid: u32) -> Option<String> {
    fs::read_link(format!("/proc/{pid}/cwd")).ok().map(|p| p.display().to_string())
}

pub fn nproc() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
}

/// Is a lock file held by someone? (Used for the older Bash script's slot files.)
pub fn lock_file_busy(path: &Path) -> bool {
    use std::os::unix::io::AsRawFd;
    let Ok(f) = fs::OpenOptions::new().read(true).open(path) else { return false };
    let r = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if r == 0 {
        unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_UN) };
        false
    } else {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices() {
        assert_eq!(slice_rel_path("claude-jobs.slice"), PathBuf::from("claude.slice/claude-jobs.slice"));
        assert_eq!(slice_rel_path("jobq.slice"), PathBuf::from("jobq.slice"));
    }

    #[test]
    fn globs() {
        assert!(glob_match("/h/vclubroom*/backend-rs*", "/h/vclubroom-wt/x/backend-rs/src"));
        assert!(glob_match("/h/a?c", "/h/abc"));
        assert!(!glob_match("/h/a?c", "/h/abbc"));
        assert!(glob_match("*", ""));
        assert!(!glob_match("/h/x", "/h/xy"));
        assert!(glob_match("/h/x*", "/h/x"));
    }

    #[test]
    fn stat_parsing() {
        let (ppid, name) = proc_parent_and_name(std::process::id()).unwrap();
        assert!(ppid > 0);
        assert!(!name.is_empty());
    }
}
