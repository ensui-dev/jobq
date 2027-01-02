# jobq

A resource-aware job queue for a shared Linux workstation. Many people or agents start heavy commands (builds, test suites, fuzzers) on one machine. `job -- <command>` runs each command when the machine actually has room, instead of using a fixed slot count, and steps in while jobs run if memory gets tight.

```
job -- cargo test
job --need 4G -- ./gradlew build
job --status
```

Linux only. It needs cgroup v2 and a systemd user session (`systemd-run --user`). It's written in Rust, with no async runtime and five small dependencies.

## How it decides

`jobq daemon` holds the queue. Each `job` asks it for a place, then runs the command itself. That keeps stdin, stdout, the terminal, Ctrl-C and the exit code the same as running the command directly. Each job runs in its own systemd scope with a hard memory cap (`MemoryMax`, default 6G) and a low CPU weight.

**Admission:**
- `min_jobs` (2) always run, once `min_available` (2G) is free. The longest a job waits for that is `max_low_memory_wait_secs`.
- Up to `max_jobs` (8) run when all of these hold:
  - **Memory with reservations.** Every running job reserves the larger of its expected peak and the highest it has reached so far, for its whole run. A new job starts only if `MemAvailable − (what running jobs may still grow into) − (its own expected peak) ≥ reserve` (4G). So a job whose memory grows late in its run can't be overbooked.
  - **No stalls.** System memory PSI is below `memory_psi_limit`. CPU and IO PSI of the interactive programs (`interactive_cgroup`, default `app.slice`) are below `interactive_psi_limit`. System CPU PSI is below `cpu_psi_limit`.
  - **The slice has room.** The job slice's held memory plus growth plus the new job stays under the slice's `MemoryHigh`.
  - **Settle.** `settle_secs` have passed since the youngest running job started, so its effect shows up in the readings.
- **Expected peak:** `--need` if given. Otherwise the largest peak of the last 5 runs of the same command in the same folder, times 1.25. A run that hit its cap makes the next estimate the cap itself. With no history, `default_need` (1.5G).

**Ordering:**
- **Fair share.** Waiting jobs are ordered by how many jobs their session is running (fewest first), then by arrival. A session is the nearest ancestor process named in `session_ancestors`, otherwise the Unix session. While other sessions wait, one session holds at most `session_share` (half) of `max_jobs`.
- **Backfill.** A job that doesn't fit doesn't block smaller jobs behind it.
- **Starvation guard.** Once the oldest job has waited `backfill_protect_secs` (10 min), nobody passes it.
- **Pools.** `[[pool]]` entries reserve extra places for jobs from given folders, or started with `JOB_POOL=<name>`.

**Watchdog** (runs every second, and immediately on a kernel PSI trigger):
- **Pause.** If memory PSI reaches `freeze.memory_psi` or MemAvailable drops below `freeze.available_floor`, it pauses the youngest job with `systemctl freeze`. It never pauses the oldest job, so the queue always makes progress. Jobs started with `--no-freeze` are skipped.
- **Resume.** Paused jobs resume, oldest first, once memory has been clear for `thaw_hold_secs`.
- **Last resort.** If MemAvailable stays below `freeze.critical_available`, it kills the youngest job. Jobs started with `--restartable` run again, at most 3 times. It never leaves jobs paused: a new daemon resumes anything a crashed one left paused.

**Shared build tokens.** A GNU make jobserver (FIFO, make ≥ 4.4) is passed to cargo through `CARGO_MAKEFLAGS`, and to ninja through `MAKEFLAGS`. Builds in different jobs then share the CPUs instead of each using all of them.
- Commands that set their own `-j`/`--jobs`, or `CARGO_BUILD_JOBS`, keep their limit and don't get the pool.
- `make` isn't given the pool, because that would turn a serial build parallel.
- Tokens lost by killed tools are refilled whenever no job runs.

**Edge cases handled:**
- A `job` started inside a job runs directly, inside the parent's limits, instead of deadlocking in the queue.
- A client that dies while waiting leaves the queue. A job whose client died is tracked until its cgroup ends.
- If the daemon restarts, running jobs keep running and re-register, and waiting jobs keep their place.
- If the daemon is down, `job` starts it. If that fails, `job` falls back to a lock-file queue with `min_jobs` places, still with the memory cap.
- A config error never stops the queue: defaults are used, and the error shows in `job --status` and the log.

## Install

```
cargo build --release
install -m755 target/release/jobq ~/.local/bin/jobq
ln -sf jobq ~/.local/bin/job
cp contrib/jobq.slice contrib/jobq.service ~/.config/systemd/user/
systemctl --user daemon-reload && systemctl --user enable --now jobq.service
jobq check-config
```

## Files

| | |
|---|---|
| `~/.config/jobq/config.toml` | config; every key is optional (see `src/config.rs` for all keys and defaults) |
| `~/.local/state/jobq/decisions.log` | every start, end, pause, resume and kill, plus why the head of the queue waits |
| `~/.local/state/jobq/history.tsv` | peak memory per command, used for the next estimate |
| `$XDG_RUNTIME_DIR/jobq/` | socket, jobserver FIFO and fallback locks |

Only your user can open `~/.local/state/jobq/` and `$XDG_RUNTIME_DIR/jobq/`: their files hold commands and folder names.

## Recommended system settings (root)

These protect interactive programs further. jobq works without them.
- **MGLRU thrash protection:** `echo 1000 > /sys/kernel/mm/lru_gen/min_ttl_ms`. The kernel then kills a process instead of thrashing when the working set can't fit.
- **systemd-oomd**, with `ManagedOOMMemoryPressure=kill` on the jobs' slice: a backstop that kills jobs under sustained pressure.
  Check `oomctl` afterwards: some terminals (Ghostty, for one) set `ManagedOOMMemoryPressure=kill` on each window, so oomd may kill a whole terminal and everything in it. Turn that off per window with `systemctl --user set-property --runtime <scope> ManagedOOMMemoryPressure=auto` if you don't want it.
- **zram swap**, so memory pressure builds gradually instead of turning into a freeze.

## Tests

`cargo test` covers the decision rules. `contrib/integration-test.sh [binary]` runs 21 end-to-end checks against a private daemon and slice, and is safe to run next to a live jobq.

## Taking part

Bug reports, ideas and changes are welcome: [CONTRIBUTING.md](CONTRIBUTING.md) says how. Report a security problem privately, as [SECURITY.md](SECURITY.md) describes.

## Licence

MIT. See [LICENSE](LICENSE).
