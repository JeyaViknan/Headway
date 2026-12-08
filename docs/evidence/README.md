# Evidence

What this folder shows, in one place. Every number here is copied from the output of a command
in this repository; none is estimated. The full run is from 8 Dec 2026, 20:58–21:22 IST on commit
[`5662879`](https://github.com/JeyaViknan/Headway/commit/5662879a4d0c3ea0d300d0b025eb5ae07b74aaff), an Apple M2 laptop
(8 GB) with Docker Desktop 28.4 (8 CPUs, 3.8 GiB for Docker).

## What it demonstrates

1. **Nothing lost, nothing out of order, under failure.** In the latest full run, 103 of
   103 checks passed. Across the 12 scenarios that send traffic, 418,028 of 418,028
   expected deliveries arrived, 0 requests were sent before their predecessor was
   delivered, and 0 failed the partner's signature check. That includes a rolling deploy
   (22,500 of 22,500), a `kill -9` of a worker (takeover after 10.1s), a frozen
   worker that woke up (0 requests sent on its stale lease) and a Postgres crash
   (12,000 of 12,000).
2. **Duplicates stay inside the guarantee.** 24 duplicate deliveries in the whole run
   (24 in `zombie-worker`), all with their original delivery ID (0 mismatched). Duplicates are only
   expected after a crash, a timeout or a lost lease.
3. **Fair under a flood.** With tenant A's 100,000-event flood queued, tenant B's p95 was
   174ms (limit 2 s). With weights 3:1 and both backlogged, deliveries split 3.00 : 1.
4. **The pipeline blocks bad deploys.** One green run published the image; a failing test and an
   image with critical CVEs each skipped the deploy. All three runs are public: [ci.md](ci.md).
5. **The design came first.** Commit
   [`6097b77`](https://github.com/JeyaViknan/Headway/commit/6097b77) ("design v0 naming the hard
   core", 14:48 IST) predates the first code commit,
   [`9c12057`](https://github.com/JeyaViknan/Headway/commit/9c12057) (15:05 IST).

## Files

| File | What it is |
|---|---|
| [scorecard.md](scorecard.md) | The latest full run, by scenario and by risk, with every check |
| [scorecard.json](scorecard.json) | The same run as the harness wrote it |
| [verify-output.txt](verify-output.txt) | The harness's console output for that run |
| [tests.txt](tests.txt) | `make lint` and `make test-integration` output from the same clone |
| [cve-gate.txt](cve-gate.txt) | `make demo-cve-gate`: the scan blocking a 2021 base image and passing the real one |
| [ci.md](ci.md) | The GitHub Actions runs: one green, two blocked, with links |

## The run

Every step ran, one after another, in a fresh clone of commit `5662879`:

| Step | Command | Result | Time |
|---|---|---|---|
| Lint | `make lint` | passed | 1 s |
| Unit and integration tests, race detector on | `make test-integration` | passed: 8 packages; a verbose re-run in the same clone listed 55 tests, 0 failed or skipped ([tests.txt](tests.txt)) | 37 s |
| Every scenario | `make verify` | passed: 103/103 checks | 16 min |
| CVE gate | `make demo-cve-gate` | see below | 467 s |

**The CVE gate run found a bug in the demo target, now fixed.** In that run, Trivy failed to
download its vulnerability database for the first scan, and the old `demo-cve-gate` still printed
"BLOCKED", because it treated any failed scan as a block. The target now downloads the database
first and reports a block only when Trivy lists critical CVEs; any other failure stops it with an
error. Run again after the fix, it blocked the 2021 image on 4 critical CVEs and passed the real
image: [cve-gate.txt](cve-gate.txt). The CI gate was never affected: it fails on any scan error,
so a database outage skips the deploy rather than letting an image through.

## Limits of this evidence

- **Timings come from one laptop.** The latency and ratio targets have margin on this machine; a
  much slower one could miss a timing target while the correctness checks still pass.
- **CI runs part of the suite.** CI runs Level 1, the rolling deploy and `kill -9` on every push.
  The full suite (all 15 scenarios) takes about 16 min and is run locally; this folder is
  its record.
- **GitHub keeps Actions logs for a limited time.** [ci.md](ci.md) records what the runs showed.
