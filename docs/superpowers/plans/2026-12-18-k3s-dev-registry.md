# k3s Dev Registry and Git-Build E2E Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One chart flag deploys a dev registry and wires `--build` to it on k3s, every related value stays settable, and the helm and compose e2e each prove a git-source build end to end.

**Architecture:** A `registry:2` Deployment + NodePort Service under `devDependencies.registry`. Two helpers resolve the effective registry and the dev registry address; `worker.yaml` and `buildkitd.yaml` read them. The image reference is the Service name; a k3s `registries.yaml` mirror maps that name to the NodePort for the node's containerd.

**Tech Stack:** Helm templates, the chart's render check (`deploy/helm/check.sh`, run by `test.yaml`), GitHub Actions, k3s, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-12-18-k3s-dev-registry-design.md`

## Global Constraints

- Service and Deployment name: `aaiclick-registry`, label `app: aaiclick-registry`.
- Defaults: `enabled: false`, `image: registry:2`, `nodePort: 30500`. The port is fixed at 5000 (no `port` value): the k3s mirror key and the NetworkPolicy both depend on it.
- Image reference with the flag on and `env.registry` empty: `aaiclick-registry:5000`.
- Flag on: empty `env.registry` defaults to the dev registry, a non-empty value wins; the dev registry is appended to `buildkit.insecureRegistries` and its egress rule to `buildkit.networkPolicy.extraEgress`; user entries are kept.
- Flag off: the chart renders exactly as today.
- `registry.enabled` is independent of `devDependencies.enabled` (which keeps gating only the databases).
- Docs follow the `markdown-style` skill; behavior changes follow the `vmodel` skill (doc statement first, test names its req ID).
- CLAUDE.md: all imports at top of file, no `__all__`, no history comments.

## Review Focus

- `helm upgrade --reuse-values` from a release without the `devDependencies.registry` key: must render, not nil-pointer. Test in Task 1.
- Flag on with a user `env.registry`: worker pushes to the user's registry, not the dev one. Test in Task 1.
- Flag on with user `insecureRegistries` / `extraEgress`: both the user's and the dev entries render. Test in Task 1.
- The worker's cache probe (`docker buildx imagetools inspect`) against a plain-HTTP registry: if it speaks HTTPS it always misses and every run rebuilds. Checked by the helm e2e itself (Task 2).
- An unauthenticated registry on a NodePort: anyone reaching the node can pre-push a job's tag. Docs warning in Task 1.
- No `registries.yaml` on the node: the Pod sits in `ImagePullBackOff`. Docs warning in Task 1 (not testable in render).
- `nodePort` changed from 30500: the docs recipe must say the mirror endpoint follows it. Docs line in Task 1.

---

### Task 1: Chart registry, wiring helpers, docs

**Files:**
- Create: `deploy/helm/aaiclick/templates/registry.yaml`
- Modify: `deploy/helm/aaiclick/values.yaml` (under `devDependencies:`)
- Modify: `deploy/helm/aaiclick/templates/_helpers.tpl`
- Modify: `deploy/helm/aaiclick/templates/worker.yaml:68-71`
- Modify: `deploy/helm/aaiclick/templates/buildkitd.yaml:14-18,112-114`
- Modify: `deploy/helm/check.sh`
- Modify: `docs/user_guide/deployment.md` (values table near line 208; warning near line 371)
- Modify: `docs/contributor/testing.md` ("Deployment tests")

**Interfaces:**
- Produces: helper `aaiclick.devRegistry` → `aaiclick-registry:5000` or empty; helper `aaiclick.registry` → `env.registry`, else `aaiclick.devRegistry`. Both take the root context and read `.Values.devDependencies.registry | default dict`.

- [ ] **Step 1: Write the doc statement**

In `docs/user_guide/deployment.md`, directly after the "`build` sources need buildkitd and a registry" warning, add a section "Proposed dev setup for local k3s". No `req:` marker: `docs/contributor/testing.md` ("Deployment tests") keeps chart statements out of pytest, and the checker fails a marker no test tags. Its proof is `check.sh` and the helm e2e; add the registry renders and the git-build round trip to that page's `check.sh` and helm e2e bullets. Content, in this order:

1. One sentence: `devDependencies.registry.enabled` deploys an ephemeral `registry:2`, points `env.registry` at it when empty, and adds it to buildkitd's plain-HTTP registries and egress rules.
2. The short values file from the spec (`devDependencies.enabled` + `devDependencies.registry.enabled`).
3. The `registries.yaml` block from the spec, with: restart k3s after writing it; the endpoint port is `devDependencies.registry.nodePort`.
4. A `!!! warning` titled "Without the mirror, task Pods stay in `ImagePullBackOff`": the node's containerd cannot resolve the Service name.
   A second `!!! warning` titled "The dev registry takes pushes from anyone who reaches the node": it has no authentication and listens on the NodePort of every node address, and an image pushed under a job's tag is what that job then runs. Keep it to a machine only you reach.
5. The long form: the same setup with `env.registry`, `buildkit.insecureRegistries`, `buildkit.networkPolicy.extraEgress` written out (the spec's long-form block), for a registry the chart does not deploy.
6. Two ways to get an image, each then `run-job` through `kubectl exec`:
   - from git, no host Docker: `register-job --build --git-remote ...`;
   - built on the host: `docker build -t localhost:30500/myjob:dev . && docker push localhost:30500/myjob:dev`, then `register-job --image aaiclick-registry:5000/myjob:dev`. Follow it with the spec's `**Why:**` paragraph (host build and push, not an uploaded build context), since the spec is deleted once this lands. Say that this replaces `docker save | k3s ctr images import`, and that a re-pushed tag needs a new tag name or `imagePullPolicy` to be picked up (check what the kubernetes runner sets before writing that sentence).
7. One line: multi-node uses the same NodePort and mirror on every node; evaluation only, use a real registry in production.

Add a row to the Configure table: `devDependencies.registry.enabled`, `.image`, `.nodePort` — "In-chart dev registry for `--build`; fills `env.registry` when empty".

- [ ] **Step 2: Write the failing checks**

Append to `deploy/helm/check.sh`, using its `render` / `has` / `lacks` helpers. Every render passes `--set devDependencies.enabled=true` (the chart refuses to render without a database):

| Label              | Extra `--set`                                                                                                                                  | Asserts                                                                                                                                                              |
|--------------------|------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `registryOff`      | none                                                                                                                                           | lacks `aaiclick-registry`, lacks `AAICLICK_REGISTRY`                                                                                                                 |
| `registryOn`       | `devDependencies.registry.enabled=true`                                                                                                        | has `name: aaiclick-registry`, `type: NodePort`, `nodePort: 30500`, `value: "aaiclick-registry:5000"`, `[registry."aaiclick-registry:5000"]`, `app: aaiclick-registry` under the NetworkPolicy (`-s templates/buildkitd.yaml`) |
| `registryUserVals` | the flag, `env.registry=my.registry/team`, `buildkit.insecureRegistries={other:5000}`, `buildkit.networkPolicy.extraEgress[0].ports[0].port=8080` | has `value: "my.registry/team"`, lacks `value: "aaiclick-registry:5000"`, has both `[registry."other:5000"]` and `[registry."aaiclick-registry:5000"]`, has `port: 8080` |
| `registryNoKey`    | `devDependencies.registry=null`                                                                                                                | renders (the `helm upgrade --reuse-values` case), lacks `aaiclick-registry`                                                                                          |

- [ ] **Step 3: Run to verify they fail**

Helm is not on `PATH` in the cloud container. `claudeai/setup_k3s.sh` installs the CI-pinned helm into `.cache/k3s` (and starts k3s); use that binary. If the download is blocked, say so and rely on CI.

Run: `bash deploy/helm/check.sh`
Expected: `FAIL [registryOn]: missing: name: aaiclick-registry`.

- [ ] **Step 4: Implement**

- `values.yaml`: `devDependencies.registry` block with the three defaults and a comment: evaluation only, no persistence, needs the k3s mirror (point at the docs section).
- `_helpers.tpl`: `aaiclick.devRegistry` and `aaiclick.registry` as in Interfaces, with the `default dict` guard and a comment mirroring `aaiclick.githubAppId`'s.
- `templates/registry.yaml`: copy `test_e2e/kubernetes/chart/templates/registry.yaml` (same names, port 5000, NodePort Service, `/v2/` readinessProbe — the probe is what makes `helm install --wait` wait for the registry), gate it on the flag and read `.Values.devDependencies.registry.image` / `.nodePort`.
- `worker.yaml`: `AAICLICK_REGISTRY` from `include "aaiclick.registry" .`, emitted when non-empty.
- `buildkitd.yaml`: the toml `range` runs over `insecureRegistries` plus `aaiclick.devRegistry` when non-empty; the NetworkPolicy appends an egress rule to `podSelector app: aaiclick-registry`, port 5000, after the user's `extraEgress`.

- [ ] **Step 5: Run to verify they pass**

Run: `bash deploy/helm/check.sh && pytest aaiclick/test_vmodel.py -q`
Expected: no `FAIL` line, exit 0; vmodel PASS.

- [ ] **Step 6: Commit**

```bash
git add deploy/helm docs/user_guide/deployment.md docs/contributor/testing.md
git commit -m "Helm: optional dev registry that wires --build on k3s"
```

---

### Task 2: Helm e2e — git-source `--build` round trip

**Files:**
- Create: `test_e2e/fixtures/git_build/Dockerfile`
- Modify: `.github/workflows/_helm-e2e-reusable.yaml`

**Interfaces:**
- Consumes: Task 1's flag; mirror name `aaiclick-registry:5000`, NodePort `30500`.
- Produces: `test_e2e/fixtures/git_build/Dockerfile`, reused by Task 3.

- [ ] **Step 1: Add the fixture Dockerfile**

```dockerfile
# Built from a git source by the helm and compose e2e. A shell-entry task
# needs only python in the image (test_e2e/runner_flow.py runs them on the same base).
FROM python:3.12
```

- [ ] **Step 2: Edit the workflow**

1. Before "Install k3s and Helm": a step writing `/etc/rancher/k3s/registries.yaml` (`sudo mkdir -p /etc/rancher/k3s` first) with the mirror from the spec.
2. "Install chart": add `--set devDependencies.registry.enabled=true`.
3. New step "Smoke: git-source build runs from the dev registry":
   - `register-job shell.placeholder --name helm-build --build --git-remote https://github.com/${{ github.repository }}.git --dockerfile test_e2e/fixtures/git_build/Dockerfile`
   - `run-job helm-build --git-sha ${{ github.sha }} --entry-type shell --command "python -c 'print(42)'" --progress --timeout 600` — `--progress` blocks and exits non-zero unless the job completes, so no poll loop.
   - The image was pushed: `curl -fsS http://localhost:30500/v2/aaiclick-job/tags/list` contains `${{ github.sha }}` as a substring (the tag is `<sha>-<sanitised dockerfile path>`).
   - The worker's cache probe reaches the plain-HTTP registry: `kubectl exec deploy/aaiclick-worker -- docker buildx imagetools inspect aaiclick-registry:5000/aaiclick-job:<that tag>` exits 0. On failure print a `::warning::` and continue: a miss only costs a rebuild, so it must not block a release. The fix belongs in `docker_build._registry_has_image` and is a design change to report, not to patch in this step.
4. Update the header comment: the workflow now also proves a git-source `--build`.

Check the worker Deployment's name in `templates/worker.yaml` before writing the exec.

- [ ] **Step 3: Verify**

Run: `python -c "import yaml; yaml.safe_load(open('.github/workflows/_helm-e2e-reusable.yaml'))"`
Expected: no error. Then try the real thing: `claudeai/setup_k3s.sh` starts k3s in the cloud container — write the mirror, install the chart with the flag on and run the step's commands by hand. If k3s or rootless buildkitd does not come up there, say so; the workflow itself only runs from `publish.yaml` at release, so do not claim it green.

- [ ] **Step 4: Commit**

```bash
git add test_e2e/fixtures/git_build .github/workflows/_helm-e2e-reusable.yaml
git commit -m "Helm e2e: git-source --build round trip on the dev registry"
```

---

### Task 3: Compose e2e — git-source `--build` round trip

**Files:**
- Modify: `test_e2e/compose/test_stack_e2e.py`
- Modify: `.github/workflows/_compose-e2e-reusable.yaml`
- Modify: `docs/user_guide/deployment.md` (Compose section, near the `worker.AAICLICK_REGISTRY` table row)
- Modify: `docs/contributor/testing.md` ("Deployment tests": the `test_e2e/compose/` bullet gains the git-build round trip)

**Interfaces:**
- Consumes: `test_e2e/fixtures/git_build/Dockerfile` (Task 2); `GITHUB_REPOSITORY` and `GITHUB_SHA`, which Actions exports to every step.
- Produces: doc req ID `user_guide/deployment/compose-git-build`.

- [ ] **Step 1: Write the doc statement**

In the Compose section: `<!-- req: compose-git-build -->` and one sentence — the stack's `registry` and `buildkitd` build a `--build` job's image from its git source and the task runs as a container from that image — followed by the `register-job --build` / `run-job` commands through `docker compose exec -T server`. If the Compose section does not already say it, add: on Linux the host must resolve `host.docker.internal` (an `/etc/hosts` line to `127.0.0.1`).

- [ ] **Step 2: Write the failing test**

Give `_compose_exec` a keyword `timeout: float = EXEC_TIMEOUT_S`. New test:

```python
BUILD_TIMEOUT_S = 600


# req: user_guide/deployment/compose-git-build
@pytest.mark.skipif("GITHUB_SHA" not in os.environ, reason="needs a pushed commit to build")
def test_git_build_round_trip(compose_dir):
    remote = f"https://github.com/{os.environ['GITHUB_REPOSITORY']}.git"
    sha = os.environ["GITHUB_SHA"]
    aaiclick = ("python", "-m", "aaiclick")
    _compose_exec(
        compose_dir, "server", *aaiclick, "register-job", "shell.placeholder", "--name", "compose-build",
        "--build", "--git-remote", remote, "--dockerfile", "test_e2e/fixtures/git_build/Dockerfile",
    )
    # --progress blocks and exits non-zero unless the job completes.
    _compose_exec(
        compose_dir, "server", *aaiclick, "run-job", "compose-build", "--git-sha", sha,
        "--entry-type", "shell", "--command", "python -c 'print(42)'",
        "--progress", "--timeout", str(BUILD_TIMEOUT_S),
        timeout=BUILD_TIMEOUT_S + EXEC_TIMEOUT_S,
    )
    tags = json.loads(urllib.request.urlopen("http://localhost:5000/v2/aaiclick-job/tags/list", timeout=10).read())
    assert any(tag.startswith(sha) for tag in tags["tags"])
```

- [ ] **Step 3: Edit the workflow**

Before "Start stack": `echo "127.0.0.1 host.docker.internal" | sudo tee -a /etc/hosts` — the host daemon pulls the built image by that name, and resolved to loopback it is also treated as plain HTTP (same step as `_docker-e2e-reusable.yaml`).

- [ ] **Step 4: Verify locally**

Run: `pytest test_e2e/compose -m compose_e2e -v` (stack not running here)
Expected: all SKIPPED, collection clean. Then `pytest aaiclick/test_vmodel.py -v`: PASS.
If Docker works in the container, run the stack from `deploy/compose` and the test for real with `GITHUB_REPOSITORY` and `GITHUB_SHA` set to a pushed commit; otherwise say it was not run.

- [ ] **Step 5: Commit**

```bash
git add test_e2e/compose .github/workflows/_compose-e2e-reusable.yaml docs/user_guide/deployment.md docs/contributor/testing.md
git commit -m "Compose e2e: git-source --build round trip"
```

---

### Task 4: Finish

- [ ] Run `ruff check . && ruff format --check .` and the full local suite the repo's CI runs for a docs + chart change (`bash deploy/helm/check.sh` where helm is available, `pytest aaiclick/test_vmodel.py`).
- [ ] Push, then use the `check-pr` skill (CLAUDE.md).
- [ ] Delete the spec and this plan file in the final commit (CLAUDE.md: remove both once implemented).
