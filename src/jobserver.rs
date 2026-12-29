//! A machine-wide GNU make jobserver (FIFO style, make >= 4.4), shared by every job, so the
//! cargo/ninja builds inside separate jobs split the CPUs instead of each using all of them.
//!
//! Tokens are single bytes in a named pipe. A build tool takes one per extra parallel task and
//! puts it back when done. A tool that is SIGKILLed can't put its tokens back, so the daemon
//! refills the pipe to the full count whenever no job is running.

use std::ffi::CString;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

pub struct Jobserver {
    pub path: PathBuf,
    pub tokens: usize,
    pipe: File,
}

impl Jobserver {
    pub fn create(dir: &Path, tokens: usize) -> io::Result<Jobserver> {
        let path = dir.join("jobserver.fifo");
        let _ = std::fs::remove_file(&path);
        let c = CString::new(path.as_os_str().as_bytes()).map_err(io::Error::other)?;
        if unsafe { libc::mkfifo(c.as_ptr(), 0o600) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // O_RDWR keeps the pipe open with no other readers or writers, so clients never see EOF.
        let pipe = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)?;
        let mut js = Jobserver { path, tokens: tokens.max(1), pipe };
        js.refill()?;
        Ok(js)
    }

    /// Empty the pipe and put back exactly `tokens` tokens.
    pub fn refill(&mut self) -> io::Result<()> {
        let mut buf = [0u8; 4096];
        loop {
            match self.pipe.read(&mut buf) {
                Ok(0) => break,
                Ok(_) => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
        self.pipe.write_all(&vec![b'+'; self.tokens])
    }

    /// Tokens currently in the pipe (not taken by any tool).
    pub fn available(&self) -> Option<usize> {
        let mut n: libc::c_int = 0;
        use std::os::unix::io::AsRawFd;
        if unsafe { libc::ioctl(self.pipe.as_raw_fd(), libc::FIONREAD, &mut n) } == 0 {
            Some(n.max(0) as usize)
        } else {
            None
        }
    }

    /// The MAKEFLAGS value that points a tool at this jobserver.
    pub fn makeflags(&self) -> String {
        format!(" -j{} --jobserver-auth=fifo:{}", self.tokens + 1, self.path.display())
    }
}

/// Environment for a job. cargo (via CARGO_MAKEFLAGS) always gets the jobserver, because it is
/// parallel by default anyway. MAKEFLAGS is set only for ninja/samu: setting it for make would turn
/// a serial `make` into a parallel one, which can break Makefiles that aren't parallel-safe.
pub fn env_for(js: &Jobserver, argv: &[String], inherited_makeflags: Option<&str>) -> Vec<(String, String)> {
    // A parent make already coordinates this job: leave it alone.
    if inherited_makeflags.map(|m| m.contains("--jobserver-auth")).unwrap_or(false) {
        return vec![];
    }
    // An explicit parallelism limit (`cargo build -j2`, `ninja -j4`, also inside `sh -c "..."`) is
    // kept: cargo ignores -j when it finds a jobserver, and such limits are often there to save memory.
    if has_explicit_jobs(argv) {
        return vec![];
    }
    let flags = js.makeflags();
    let mut env = vec![("CARGO_MAKEFLAGS".to_string(), flags.clone())];
    let tool = argv.first().map(|a| a.rsplit('/').next().unwrap_or(a).to_string()).unwrap_or_default();
    if tool == "ninja" || tool == "samu" {
        env.push(("MAKEFLAGS".to_string(), flags));
    }
    env
}

/// Does the command set its own parallelism: -j, -jN, -j N, --jobs, --jobs=N (anywhere, also
/// inside a shell string)?
pub fn has_explicit_jobs(argv: &[String]) -> bool {
    argv.iter().flat_map(|a| a.split_whitespace()).any(|w| {
        w == "-j" || w == "--jobs" || w.starts_with("--jobs=") || (w.starts_with("-j") && w[2..].chars().all(|c| c.is_ascii_digit()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_jobs() {
        let v = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert!(has_explicit_jobs(&v(&["cargo", "build", "-j2"])));
        assert!(has_explicit_jobs(&v(&["cargo", "test", "-j", "2"])));
        assert!(has_explicit_jobs(&v(&["cargo", "build", "--jobs=3"])));
        assert!(has_explicit_jobs(&v(&["sh", "-c", "cd x && cargo build -j2 -q"])));
        assert!(!has_explicit_jobs(&v(&["cargo", "build", "--release"])));
        assert!(!has_explicit_jobs(&v(&["python3", "-json", "x"])));
    }

    #[test]
    fn fifo_tokens_and_refill() {
        let dir = std::env::temp_dir().join(format!("jobq-js-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut js = Jobserver::create(&dir, 3).unwrap();
        assert_eq!(js.available(), Some(3));
        // a client takes two tokens and is killed without giving them back
        let mut c = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK).open(&js.path).unwrap();
        let mut b = [0u8; 2];
        c.read_exact(&mut b).unwrap();
        assert_eq!(js.available(), Some(1));
        js.refill().unwrap();
        assert_eq!(js.available(), Some(3));
        assert!(js.makeflags().contains("--jobserver-auth=fifo:"));
        let env = env_for(&js, &["cargo".into(), "build".into()], None);
        assert_eq!(env.len(), 1);
        let env = env_for(&js, &["/usr/bin/ninja".into()], None);
        assert_eq!(env.len(), 2);
        let env = env_for(&js, &["make".into()], Some(" -j4 --jobserver-auth=fifo:/x"));
        assert!(env.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
