# Security

## Report a problem
**Privately:** on GitHub, the repository's **Security** tab, then **Report a vulnerability**. Only the maintainers see it. That is the right
way when somebody could be harmed before there is a fix, or when you're unsure. For everything else an ordinary issue is fine.

Please write the commit, your distribution, what an attacker needs and what they get, and the smallest way to see it. Logs and
`job --status` contain commands and folder names: remove what isn't for others.

## What jobq protects, and what it doesn't
jobq runs as you, with your rights, and never needs root. Its socket, its FIFO and its locks are in a folder that only your user can open.

**What counts:**
* Another user of the machine can reach the daemon, read your commands, or start, pause or end something.
* jobq pauses or ends a process it didn't start.
* A command runs with other arguments, in another folder or with more rights than you gave it.
* A file that somebody else can write (a link in a temporary folder, for example) makes jobq write or delete in the wrong place.

**What doesn't:**
* Something that already runs as your user. It can do whatever you can, with or without jobq.
* A job that escapes its memory limit on purpose. The limits keep well-meant commands from freezing the machine. They aren't a sandbox:
  don't use jobq to contain programs you don't trust.

## What happens next
* We aim to answer within **7 days** and to tell you what we plan.
* We fix it on `main`. There is no older version that gets fixes of its own.
* The problem and its fix are published together, with your name if you want it. If a fix takes longer than **90 days**, we describe the
  problem without it, so that people can decide for themselves. We tell you before.

This is a volunteer project. There is no reward for reports except thanks.
