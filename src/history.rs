//! Peak-memory history: what each kind of job really used, to estimate the next run.
//!
//! File format (tab-separated, append-only, compacted when large):
//!   key  peak_mb  cap_hit(0|1)  unix_time  command
//! The key is a hash of the folder plus the first three words of the command.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::Write;
use std::path::PathBuf;

const KEEP_PER_KEY: usize = 20;
const COMPACT_BYTES: u64 = 1 << 20;

#[derive(Debug, Clone, Copy)]
pub struct Entry {
    pub peak_mb: u64,
    pub cap_hit: bool,
    pub time: f64,
}

pub struct History {
    path: PathBuf,
    map: HashMap<String, VecDeque<Entry>>,
}

pub fn key(cwd: &str, argv: &[String]) -> String {
    let words: Vec<&str> = argv.iter().take(3).map(|s| s.as_str()).collect();
    crate::sys::fnv_hex(&format!("{cwd}|{}", words.join(" ")))
}

impl History {
    pub fn load(path: PathBuf) -> History {
        let mut map: HashMap<String, VecDeque<Entry>> = HashMap::new();
        if let Ok(text) = fs::read_to_string(&path) {
            for line in text.lines() {
                let f: Vec<&str> = line.split('\t').collect();
                if f.len() < 4 {
                    continue;
                }
                let (Ok(peak), Ok(time)) = (f[1].parse::<u64>(), f[3].parse::<f64>()) else { continue };
                let q = map.entry(f[0].to_string()).or_default();
                q.push_back(Entry { peak_mb: peak, cap_hit: f[2] == "1", time });
                if q.len() > KEEP_PER_KEY {
                    q.pop_front();
                }
            }
        }
        History { path, map }
    }

    /// Expected peak for this key: the largest of the last `runs` peaks (newer than `max_age_days`)
    /// times `margin`; a run that hit its cap makes the estimate the cap itself.
    pub fn estimate(&self, key: &str, runs: usize, margin: f64, max_age_days: u64, now: f64, cap_mb: u64) -> Option<u64> {
        let q = self.map.get(key)?;
        let cutoff = now - (max_age_days as f64) * 86400.0;
        let recent: Vec<&Entry> = q.iter().rev().filter(|e| e.time >= cutoff).take(runs.max(1)).collect();
        if recent.is_empty() {
            return None;
        }
        if recent.iter().any(|e| e.cap_hit) {
            return Some(cap_mb);
        }
        let m = recent.iter().map(|e| e.peak_mb).max().unwrap_or(0);
        Some((((m as f64) * margin).ceil() as u64).min(cap_mb))
    }

    pub fn record(&mut self, key: &str, e: Entry, cmd: &str) {
        let q = self.map.entry(key.to_string()).or_default();
        q.push_back(e);
        if q.len() > KEEP_PER_KEY {
            q.pop_front();
        }
        let cmd: String = cmd.chars().filter(|c| *c != '\t' && *c != '\n').take(100).collect();
        if let Some(dir) = self.path.parent() {
            if !dir.exists() {
                let _ = crate::config::private_dir(dir); // somebody removed it while the daemon runs
            }
        }
        if let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(&self.path) {
            let _ = writeln!(f, "{key}\t{}\t{}\t{:.0}\t{cmd}", e.peak_mb, e.cap_hit as u8, e.time);
        }
        if fs::metadata(&self.path).map(|m| m.len() > COMPACT_BYTES).unwrap_or(false) {
            self.compact();
        }
    }

    fn compact(&self) {
        let tmp = self.path.with_extension("tmp");
        let Ok(mut f) = fs::File::create(&tmp) else { return };
        for (k, q) in &self.map {
            for e in q {
                let _ = writeln!(f, "{k}\t{}\t{}\t{:.0}\t", e.peak_mb, e.cap_hit as u8, e.time);
            }
        }
        let _ = fs::rename(&tmp, &self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("jobq-test-{}-{name}", std::process::id()));
        let _ = fs::remove_file(&d);
        d
    }

    #[test]
    fn estimate_and_reload() {
        let p = tmp("hist");
        let mut h = History::load(p.clone());
        let now = 1_000_000.0;
        assert_eq!(h.estimate("k", 5, 1.25, 30, now, 6144), None);
        for peak in [100, 800, 400] {
            h.record("k", Entry { peak_mb: peak, cap_hit: false, time: now }, "cargo test");
        }
        assert_eq!(h.estimate("k", 5, 1.25, 30, now, 6144), Some(1000));
        // only the last 2 runs
        assert_eq!(h.estimate("k", 2, 1.0, 30, now, 6144), Some(800));
        // reload from disk gives the same answer
        let h2 = History::load(p.clone());
        assert_eq!(h2.estimate("k", 5, 1.25, 30, now, 6144), Some(1000));
        // old entries are ignored
        assert_eq!(h2.estimate("k", 5, 1.25, 30, now + 31.0 * 86400.0, 6144), None);
        // a cap hit raises the estimate to the cap
        h.record("k", Entry { peak_mb: 6000, cap_hit: true, time: now }, "cargo test");
        assert_eq!(h.estimate("k", 5, 1.25, 30, now, 6144), Some(6144));
        let _ = fs::remove_file(&p);
    }

    #[test]
    fn keys() {
        let a = key("/x", &["cargo".into(), "test".into(), "-p".into(), "a".into()]);
        let b = key("/x", &["cargo".into(), "test".into(), "-p".into(), "b".into()]);
        let c = key("/y", &["cargo".into(), "test".into(), "-p".into()]);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }
}
