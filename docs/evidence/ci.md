# CI evidence

The workflow is [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml). Five gates run in
parallel; the `deploy` job, which publishes the image to GitHub Container Registry, `needs` all of
them, so any red gate skips it.

```mermaid
flowchart LR
    push([push]) --> lint["lint<br/>gofmt, go vet"]
    push --> test["test<br/>race + integration<br/>+ harness self-tests"]
    push --> vuln["vulncheck<br/>govulncheck"]
    push --> image["image<br/>build, SBOM,<br/>Trivy CRITICAL gate"]
    push --> e2e["e2e<br/>Level 1, rolling deploy,<br/>kill -9"]
    lint --> deploy{{"deploy<br/>push to GHCR"}}
    test --> deploy
    vuln --> deploy
    image --> deploy
    e2e --> deploy
```

## The runs

All links are public. Each row was read from the GitHub Actions API (`gh run view`) on
8 Dec 2026; the times are UTC.

| Run | Branch and commit | lint | test | vulncheck | image | e2e | deploy | What it shows |
|---|---|---|---|---|---|---|---|---|
| [48054456215](https://github.com/JeyaViknan/Headway/actions/runs/48054456215) | `main` @ `3cdfe2c` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ published | Every gate green, so the image is published (`ghcr.io/jeyaviknan/headway:sha-3cdfe2ca3365`) |
| [48049840574](https://github.com/JeyaViknan/Headway/actions/runs/48049840574) | `demo/failing-test` @ `65cd54a` | ✅ | ❌ | ✅ | ✅ | ✅ | ⏭️ skipped | A failing test blocks the deploy |
| [48049841842](https://github.com/JeyaViknan/Headway/actions/runs/48049841842) | `demo/vulnerable-base` @ `1e045f3` | ✅ | ✅ | ✅ | ❌ | ✅ | ⏭️ skipped | A critical CVE in the image blocks the deploy |

### Green: `main` @ `3cdfe2c`

Started 11:55:29, deploy finished 12:03:02. The `e2e` job ran Level 1, a rolling deploy under
traffic and a `kill -9` of a worker against the real stack, and uploaded its scorecard as an
artifact. `deploy` pushed `sha-3cdfe2ca3365` and moved the `main` tag.

### Blocked by a failing test: `demo/failing-test`

The branch adds one file, `internal/worker/deploy_gate_demo_test.go`, whose only test calls
`t.Fatal`. The `test` job failed with:

```text
--- FAIL: TestDeployGateDemo (0.00s)
    deploy_gate_demo_test.go:7: deliberately failing test: the deploy job must not run for this commit
FAIL	github.com/jeyaviknan/headway/internal/worker	39.061s
```

Every other gate passed, and `deploy` was skipped.

### Blocked by critical CVEs: `demo/vulnerable-base`

The branch changes one line of the `Dockerfile`: the runtime base becomes `alpine:3.14.0` (2021)
instead of `gcr.io/distroless/static-debian12:nonroot`. The service code is unchanged. Trivy 0.77.0
(`--severity CRITICAL --ignore-unfixed --exit-code 1`) reported:

```text
headway:ci (alpine 3.14.0)
Total: 4 (CRITICAL: 4)
```

| Package | CVE | Installed | Fixed in |
|---|---|---|---|
| apk-tools | CVE-2021-36159 | 2.12.5-r1 | 2.12.6-r0 |
| libcrypto1.1 | CVE-2021-3711 | 1.1.1k-r0 | 1.1.1l-r0 |
| libssl1.1 | CVE-2021-3711 | 1.1.1k-r0 | 1.1.1l-r0 |
| zlib | CVE-2022-37434 | 1.2.11-r3 | 1.2.12-r2 |

The `image` job failed and `deploy` was skipped. The same block can be reproduced locally with
`make demo-cve-gate`, which builds both images and scans them with the same Trivy version.

## A red run on `main`, for completeness

[48049754012](https://github.com/JeyaViknan/Headway/actions/runs/48049754012) (`main` @ `6447531`)
passed all five gates, but `deploy` failed: GHCR answered `denied` to the first push of the
package. Commit `63fbc18` added the `org.opencontainers.image.source` label that links the package
to this repository, and every `main` run since has deployed.

## Limits of this evidence

- If Trivy cannot download its vulnerability database, the `image` job fails, so the deploy is
  skipped: the gate fails closed.
- GitHub keeps Actions logs and artifacts for a limited time. The green run's artifacts (the e2e
  scorecard and the SBOM) expire on 8 Mar 2027. The tables above record what the runs showed.
- The image tag and digest (`sha256:e24747a3…2434`) were read from the deploy log. The package is
  private on GHCR (an anonymous pull is refused), so pulling it needs access to this account.
