//! jobq: a resource-aware job queue for a shared Linux workstation.
//!
//! Invoked as `job` (or `jobq run`) it queues and runs a command; `jobq daemon` is the service.

mod client;
mod config;
mod daemon;
mod fallback;
mod history;
mod jobserver;
mod policy;
mod proto;
mod sys;

const USAGE: &str = "\
usage:
  job [options] [--] <command...>   run a heavy command when the machine has room
  job --status [--json]             show running and waiting jobs, and why they wait
  jobq daemon                       run the queue service (normally started by systemd)
  jobq run [options] [--] <command...>   same as `job`
  jobq status [--json]              same as `job --status`
  jobq check-config                 validate ~/.config/jobq/config.toml

options:
  --need <size>     expected peak memory, e.g. 4G (default: learned from past runs, else 1.5G)
  --mem <size>      hard memory cap of the job (default 6G); above it the job is killed (exit 137)
  --restartable     the job may be stopped and run again if memory runs critically low
  --no-freeze       never pause this job under memory pressure (it may still be stopped if critical)
  --no-jobserver    don't give cargo/ninja the shared build-token pool

Config: ~/.config/jobq/config.toml. Decisions are logged to ~/.local/state/jobq/decisions.log.
";

fn main() {
    let mut args: Vec<String> = std::env::args().collect();
    let prog = args.first().map(|a| a.rsplit('/').next().unwrap_or(a).to_string()).unwrap_or_default();
    args.remove(0);
    let code = if prog == "job" {
        run_like_job(args)
    } else {
        match args.first().map(|s| s.as_str()) {
            Some("daemon") => daemon::run(),
            Some("run") => run_like_job(args[1..].to_vec()),
            Some("status") => client::status(args.iter().any(|a| a == "--json")),
            Some("check-config") => {
                let (cfg, err) = config::Config::load();
                match err {
                    Some(e) => {
                        eprintln!("jobq: {e}");
                        1
                    }
                    None => {
                        println!(
                            "{}: ok (slice {}, {}..{} jobs, {} pool(s), jobserver {})",
                            config::config_path().display(), cfg.slice, cfg.min_jobs, cfg.max_jobs,
                            cfg.pools.len(), if cfg.jobserver.enabled { "on" } else { "off" }
                        );
                        0
                    }
                }
            }
            Some("--version") | Some("-V") => {
                println!("jobq {}", env!("CARGO_PKG_VERSION"));
                0
            }
            _ => {
                eprint!("{USAGE}");
                2
            }
        }
    };
    std::process::exit(code);
}

fn run_like_job(args: Vec<String>) -> i32 {
    let mut opts = client::RunOpts::default();
    let mut i = 0;
    while i < args.len() {
        let a = args[i].as_str();
        let value = |i: usize| -> Result<u64, String> {
            let v = args.get(i + 1).ok_or_else(|| format!("{a} needs a size"))?;
            config::parse_size_mb(v)
        };
        match a {
            "--status" | "-s" => return client::status(args.iter().any(|a| a == "--json")),
            "-h" | "--help" => {
                eprint!("{USAGE}");
                return 0;
            }
            "--need" | "--mem" => match value(i) {
                Ok(v) => {
                    if a == "--need" {
                        opts.need = Some(v);
                    } else {
                        opts.mem = Some(v);
                    }
                    i += 2;
                    continue;
                }
                Err(e) => {
                    eprintln!("job: {e}");
                    return 2;
                }
            },
            "--restartable" => opts.restartable = true,
            "--no-freeze" => opts.no_freeze = true,
            "--no-jobserver" => opts.no_jobserver = true,
            "--" => {
                i += 1;
                break;
            }
            _ if a.starts_with("--") => {
                eprintln!("job: unknown option {a}\n{USAGE}");
                return 2;
            }
            _ => break,
        }
        i += 1;
    }
    let cmd: Vec<String> = args[i..].to_vec();
    if cmd.is_empty() {
        eprint!("{USAGE}");
        return 2;
    }
    client::run(opts, cmd)
}
