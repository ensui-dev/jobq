# Contributing to jobq

Contributions are welcome: code, tests, documentation, bug reports, and reports from machines unlike ours (more or less memory, another
distribution, other build tools).

* Conduct: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md). Security problems: [SECURITY.md](SECURITY.md), not a public issue if you're unsure.
* Questions: open an issue. A question that the README should have answered is a fault in the README.

## Where to start
* **A job waited, paused or ended and you don't see why?** That's a good report. `job --status` and the lines around it in
  `~/.local/state/jobq/decisions.log` nearly always show the reason. Both contain commands and folder names: read them before you post them.
* **A small change:** look for issues labelled `good first issue` or `help wanted`.
* **Something bigger,** such as a new rule for who runs when: open an issue first. Such rules affect each other, and the reasons for
  today's are in the README under "How it decides".

## Your first change
1. Fork the repository and make a branch. You need Linux with cgroup v2, a systemd user session and a stable Rust.
2. `cargo test` checks the decision rules. `cargo build && contrib/integration-test.sh` runs the end-to-end tests in a private daemon,
   folder and slice; it's safe beside a jobq you use.
3. Make the change, with a test that fails without it: `src/policy.rs` for a decision, `contrib/integration-test.sh` for behaviour
   between processes.
4. Open a pull request. Say what was wrong or missing, what you did and how you tested it.

## What a pull request needs
* One subject. Unrelated clean-ups go into their own.
* Both test commands pass. There is no automatic check yet, so please say that you ran them, and on which distribution.
* The README is right afterwards, and a new setting has its default and its explanation in `src/config.rs`.
* No new dependency without a reason: there are five, on purpose.
* What must stay true:
  * The command behaves as if it had been started directly: input, output, terminal, Ctrl-C and exit code.
  * A fault in jobq never stops anybody's work: without a daemon, `job` still runs the command.
  * The oldest job is never paused, and no job stays paused for good.
  * Only jobs that jobq started are ever paused or ended.

What happens next: somebody reads it, asks or suggests changes, and merges it or says why not. This is done in spare time. If you've heard
nothing for two weeks, a reminder in the pull request is welcome. Your name stays on your commits.

## Licence
jobq is under the [MIT licence](LICENSE). By opening a pull request you agree that your contribution is under the same licence, and say
that you have the right to give it. There is no contributor licence agreement and no sign-off line.
