//! Configuration: defaults, TOML loading, size parsing and the file locations jobq uses.

use serde::Deserialize;
use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// systemd user slice the jobs run in (nested slices use dashes: "a-b.slice" lives in "a.slice").
    pub slice: String,
    /// Jobs that always run, as long as `min_available` is free.
    pub min_jobs: usize,
    /// Most shared jobs at once.
    pub max_jobs: usize,
    /// Hard memory cap of each job (MemoryMax).
    pub job_memory_max: String,
    /// Expected peak of a job with no history and no --need.
    pub default_need: String,
    /// Smallest reservation taken from history.
    pub min_need: String,
    /// MemAvailable kept free for everything else after a dynamic start.
    pub reserve: String,
    /// A guaranteed (floor) job still waits until this much is available...
    pub min_available: String,
    /// ...but no longer than this; then it runs under its cap anyway.
    pub max_low_memory_wait_secs: u64,
    /// Seconds between dynamic starts, so the last start shows up in the readings.
    pub settle_secs: u64,
    /// System memory PSI "some" avg10 above which no dynamic start happens.
    pub memory_psi_limit: f64,
    /// System CPU PSI "some" avg10 above which no dynamic start happens.
    pub cpu_psi_limit: f64,
    /// cgroup of the interactive programs to protect, relative to the user manager (e.g. "app.slice").
    pub interactive_cgroup: String,
    /// CPU or IO PSI "some" avg10 of `interactive_cgroup` above which no dynamic start happens.
    pub interactive_psi_limit: f64,
    /// After the oldest waiting job has waited this long, no other job may pass it.
    pub backfill_protect_secs: u64,
    /// Share of `max_jobs` one session may hold while other sessions are waiting.
    pub session_share: f64,
    /// A job's session is the nearest ancestor process with one of these names (else its Unix session).
    pub session_ancestors: Vec<String>,
    /// Peaks of this many recent runs are used for the estimate.
    pub history_runs: usize,
    /// The estimate is the largest recent peak times this.
    pub history_margin: f64,
    /// History older than this is ignored.
    pub history_max_age_days: u64,
    /// Also set MemoryHigh = need + 0.9 * (cap - need), so a growing job is throttled before its cap.
    pub soft_limit: bool,
    /// CPUWeight of each job.
    pub cpu_weight: u32,
    /// Decision log size before it is rotated.
    pub log_max_bytes: u64,
    /// Lock-file slots of the older Bash `job` script; busy ones count as running jobs.
    pub legacy_slot_dir: Option<String>,
    pub freeze: FreezeConfig,
    pub jobserver: JobserverConfig,
    #[serde(rename = "pool")]
    pub pools: Vec<PoolConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FreezeConfig {
    pub enabled: bool,
    /// Freeze the youngest job when memory PSI "some" avg10 reaches this...
    pub memory_psi: f64,
    /// ...or MemAvailable falls below this.
    pub available_floor: String,
    /// Condition must hold this long before a freeze.
    pub hold_secs: u64,
    /// Thaw (oldest frozen first) once PSI is below this...
    pub thaw_memory_psi: f64,
    /// ...and MemAvailable is at least this...
    pub thaw_available: String,
    /// ...for this long.
    pub thaw_hold_secs: u64,
    /// Kill the youngest job when MemAvailable stays below this...
    pub critical_available: String,
    /// ...for this long.
    pub critical_hold_secs: u64,
    /// Most jobs frozen at once.
    pub max_frozen: usize,
    /// Seconds between two freezes or two kills.
    pub cooldown_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct JobserverConfig {
    pub enabled: bool,
    /// Tokens in the shared pool; 0 = number of CPUs.
    pub tokens: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolConfig {
    pub name: String,
    /// Reserved slots of this pool, on top of the shared ones.
    #[serde(default = "one")]
    pub slots: usize,
    /// The job asked for this pool with JOB_POOL=<name> (always allowed)...
    /// ...or its folder matches one of these globs (~ is the home folder)...
    #[serde(default)]
    pub cwd: Vec<String>,
    /// ...and none of these.
    #[serde(default)]
    pub exclude_cwd: Vec<String>,
}

fn one() -> usize {
    1
}

impl Default for Config {
    fn default() -> Self {
        Config {
            slice: "jobq.slice".into(),
            min_jobs: 2,
            max_jobs: 8,
            job_memory_max: "6G".into(),
            default_need: "1536M".into(),
            min_need: "256M".into(),
            reserve: "4G".into(),
            min_available: "2G".into(),
            max_low_memory_wait_secs: 300,
            settle_secs: 15,
            memory_psi_limit: 5.0,
            cpu_psi_limit: 60.0,
            interactive_cgroup: "app.slice".into(),
            interactive_psi_limit: 20.0,
            backfill_protect_secs: 600,
            session_share: 0.5,
            session_ancestors: vec![],
            history_runs: 5,
            history_margin: 1.25,
            history_max_age_days: 30,
            soft_limit: true,
            cpu_weight: 40,
            log_max_bytes: 5 << 20,
            legacy_slot_dir: None,
            freeze: FreezeConfig::default(),
            jobserver: JobserverConfig::default(),
            pools: vec![],
        }
    }
}

impl Default for FreezeConfig {
    fn default() -> Self {
        FreezeConfig {
            enabled: true,
            memory_psi: 30.0,
            available_floor: "2G".into(),
            hold_secs: 2,
            thaw_memory_psi: 5.0,
            thaw_available: "5G".into(),
            thaw_hold_secs: 10,
            critical_available: "1G".into(),
            critical_hold_secs: 5,
            max_frozen: 4,
            cooldown_secs: 5,
        }
    }
}

impl Default for JobserverConfig {
    fn default() -> Self {
        JobserverConfig { enabled: true, tokens: 0 }
    }
}

/// Sizes in MiB, derived once from the config strings.
#[derive(Debug, Clone, Copy)]
pub struct Sizes {
    pub job_memory_max: u64,
    pub default_need: u64,
    pub min_need: u64,
    pub reserve: u64,
    pub min_available: u64,
    pub freeze_floor: u64,
    pub thaw_available: u64,
    pub critical_available: u64,
}

impl Config {
    pub fn sizes(&self) -> Result<Sizes, String> {
        let s = Sizes {
            job_memory_max: parse_size_mb(&self.job_memory_max)?,
            default_need: parse_size_mb(&self.default_need)?,
            min_need: parse_size_mb(&self.min_need)?,
            reserve: parse_size_mb(&self.reserve)?,
            min_available: parse_size_mb(&self.min_available)?,
            freeze_floor: parse_size_mb(&self.freeze.available_floor)?,
            thaw_available: parse_size_mb(&self.freeze.thaw_available)?,
            critical_available: parse_size_mb(&self.freeze.critical_available)?,
        };
        if self.min_jobs == 0 || self.max_jobs < self.min_jobs {
            return Err(format!("need 1 <= min_jobs <= max_jobs (got {} and {})", self.min_jobs, self.max_jobs));
        }
        if !(0.0..=1.0).contains(&self.session_share) {
            return Err("session_share must be between 0 and 1".into());
        }
        if s.critical_available >= s.freeze_floor && self.freeze.enabled {
            return Err("freeze.critical_available must be below freeze.available_floor".into());
        }
        Ok(s)
    }

    /// Load the config file; a missing file means defaults. Errors are returned with the defaults,
    /// so a typo never stops the queue (the error is shown in `job --status` and the log).
    pub fn load() -> (Config, Option<String>) {
        let path = config_path();
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return (Config::default(), None),
            Err(e) => return (Config::default(), Some(format!("{}: {e}", path.display()))),
        };
        match toml::from_str::<Config>(&text) {
            Ok(c) => match c.sizes() {
                Ok(_) => (c, None),
                Err(e) => (Config::default(), Some(format!("{}: {e}; using defaults", path.display()))),
            },
            Err(e) => (Config::default(), Some(format!("{}: {e}; using defaults", path.display()))),
        }
    }
}

/// "6G", "1536M", "512K", "1T" (binary units) or a plain number of MiB.
pub fn parse_size_mb(s: &str) -> Result<u64, String> {
    let t = s.trim();
    let (num, mult) = match t.char_indices().last() {
        Some((i, c)) if c.is_ascii_alphabetic() => {
            let m: f64 = match c.to_ascii_uppercase() {
                'K' => 1.0 / 1024.0,
                'M' => 1.0,
                'G' => 1024.0,
                'T' => 1024.0 * 1024.0,
                _ => return Err(format!("bad size unit in {s:?} (use K, M, G or T)")),
            };
            (&t[..i], m)
        }
        _ => (t, 1.0),
    };
    let n: f64 = num.trim().parse().map_err(|_| format!("bad size {s:?}"))?;
    if n.is_nan() || n < 0.0 || !n.is_finite() {
        return Err(format!("bad size {s:?}"));
    }
    Ok((n * mult).round() as u64)
}

fn env_dir(var: &str) -> Option<PathBuf> {
    std::env::var_os(var).filter(|v| !v.is_empty()).map(PathBuf::from)
}

pub fn home() -> PathBuf {
    env_dir("HOME").unwrap_or_else(|| PathBuf::from("/"))
}

pub fn uid() -> u32 {
    unsafe { libc::getuid() }
}

pub fn config_path() -> PathBuf {
    if let Some(p) = env_dir("JOBQ_CONFIG") {
        return p;
    }
    env_dir("XDG_CONFIG_HOME").unwrap_or_else(|| home().join(".config")).join("jobq/config.toml")
}

pub fn runtime_dir() -> PathBuf {
    if let Some(p) = env_dir("JOBQ_RUNTIME_DIR") {
        return p;
    }
    env_dir("XDG_RUNTIME_DIR").unwrap_or_else(|| PathBuf::from(format!("/run/user/{}", uid()))).join("jobq")
}

pub fn state_dir() -> PathBuf {
    if let Some(p) = env_dir("JOBQ_STATE_DIR") {
        return p;
    }
    env_dir("XDG_STATE_HOME").unwrap_or_else(|| home().join(".local/state")).join("jobq")
}

pub fn socket_path() -> PathBuf {
    runtime_dir().join("jobq.sock")
}

/// Make a folder that only this user can open. One that is already there and open to others is closed.
pub fn private_dir(dir: &Path) -> io::Result<()> {
    if let Some(parent) = dir.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::DirBuilder::new().mode(0o700).create(dir) {
        Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
        _ => {}
    }
    let m = fs::metadata(dir)?;
    if !m.is_dir() {
        return Err(io::Error::new(io::ErrorKind::AlreadyExists, "not a folder"));
    }
    if m.permissions().mode() & 0o777 != 0o700 {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Expand a leading "~/" to the home folder.
pub fn expand_home(p: &str) -> String {
    match p.strip_prefix("~/") {
        Some(rest) => format!("{}/{}", home().display(), rest),
        None if p == "~" => home().display().to_string(),
        None => p.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(parse_size_mb("6G").unwrap(), 6144);
        assert_eq!(parse_size_mb("1536M").unwrap(), 1536);
        assert_eq!(parse_size_mb("1536").unwrap(), 1536);
        assert_eq!(parse_size_mb("2048K").unwrap(), 2);
        assert_eq!(parse_size_mb(" 1.5g ").unwrap(), 1536);
        assert!(parse_size_mb("6X").is_err());
        assert!(parse_size_mb("-1G").is_err());
        assert!(parse_size_mb("").is_err());
    }

    #[test]
    fn private_dirs() {
        let base = std::env::temp_dir().join(format!("jobq-test-{}-private", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let dir = base.join("state/jobq");
        let mode = || fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        private_dir(&dir).unwrap(); // a new one, its parents too
        assert_eq!(mode(), 0o700);
        fs::write(dir.join("history.tsv"), "x").unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap(); // one from an older version
        private_dir(&dir).unwrap();
        assert_eq!(mode(), 0o700);
        assert_eq!(fs::read_to_string(dir.join("history.tsv")).unwrap(), "x");
        assert!(private_dir(&dir.join("history.tsv")).is_err()); // a file in its place
        fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn defaults_are_valid() {
        Config::default().sizes().unwrap();
    }

    #[test]
    fn parses_pools() {
        let c: Config = toml::from_str(
            "slice = \"build-jobs.slice\"\n[[pool]]\nname = \"backend\"\ncwd = [\"~/x/*\"]\n",
        )
        .unwrap();
        assert_eq!(c.pools.len(), 1);
        assert_eq!(c.pools[0].slots, 1);
        assert_eq!(c.slice, "build-jobs.slice");
        assert!(toml::from_str::<Config>("bogus = 1").is_err());
    }
}
