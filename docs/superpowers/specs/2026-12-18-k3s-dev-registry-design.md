`--build` on k3s with the Helm chart: dev registry
---

# Intent

On a single-node k3s with the official chart, a job's image comes from a registry the chart deploys, with no `docker save | k3s ctr images import`:

- built in-cluster from git, with no host Docker: `register-job --build`;
- or built on the host and pushed: `docker push localhost:30500/<image>`, then `register-job --image aaiclick-registry:5000/<image>`.

# Goals and non-goals

| Kind     | Item                                                                                             |
|----------|--------------------------------------------------------------------------------------------------|
| Goal     | One flag deploys a dev registry and wires it up; every related value is also settable on its own |
| Goal     | A documented "proposed dev setup for local k3s": values, `registries.yaml`, both image paths     |
| Goal     | Helm and compose e2e each prove a git-source `--build`                                           |
| Non-goal | Building from a local directory in-cluster (see Approaches)                                      |
| Non-goal | Registry image garbage collection (documented as a dev-registry limit)                           |
| Non-goal | A production registry: the docs say to use a real one                                            |

# Approaches

How uncommitted local code gets into a job's image:

| Approach                    | Trade-off                                                                                              | Picked |
|-----------------------------|--------------------------------------------------------------------------------------------------------|--------|
| Build on the host, push     | Two familiar commands and no new code; needs Docker (or another builder) on the host                   | Yes    |
| Upload a context tar        | No host Docker; a new image source, shared volume, size cap, cleanup, upload endpoint, tar hashing     | No     |
| Commit and `--build` (git)  | Already works; the commit must be pushed and the cluster must reach the remote                         | Kept   |

**Why:** uncommitted code reaches the cluster as an image built on the host and pushed, not as an uploaded build context. An upload needs a new image source, a volume shared by server and worker, a size cap, cleanup, an upload endpoint and reproducible tar hashing, all to avoid two `docker` commands on a machine that already has the code.

# Chart

`devDependencies.registry` deploys `registry:2` (Deployment + NodePort Service `aaiclick-registry`), ephemeral, off by default.

| Value                                  | Default      | Purpose                              |
|----------------------------------------|--------------|--------------------------------------|
| `devDependencies.registry.enabled`     | `false`      | Deploy the registry                  |
| `devDependencies.registry.image`       | `registry:2` | Registry image                       |
| `devDependencies.registry.nodePort`    | `30500`      | Port the node's containerd pulls on  |

Enabling it also fills in the related settings, each of which an explicit value overrides or extends:

| Setting                                | With the flag on                                           | Set it yourself                         |
|----------------------------------------|------------------------------------------------------------|-----------------------------------------|
| `env.registry`                         | Empty defaults to `aaiclick-registry:5000`                 | A non-empty value wins                  |
| `buildkit.insecureRegistries`          | The dev registry is appended                               | Your entries are kept                   |
| `buildkit.networkPolicy.extraEgress`   | A rule to the registry Pod is appended                     | Your rules are kept                     |

With the flag off the chart is unchanged: the three values alone wire up a registry you deploy yourself.

# One image reference for both sides

The reference is `aaiclick-registry:5000/aaiclick-job:<tag>`:

- buildkitd and the worker are Pods and resolve the Service name through cluster DNS.
- The node's containerd does not; a `registries.yaml` mirror maps the same name to the NodePort.

`localhost:<nodePort>` does not work as the reference: inside the buildkitd Pod it is the Pod itself.

# Proposed dev setup for local k3s (docs)

`docs/user_guide/deployment.md` gains this recipe under the "`build` sources need buildkitd and a registry" warning.

```yaml
# values-k3s-dev.yaml
devDependencies:
  enabled: true
  registry:
    enabled: true
```

```yaml
# /etc/rancher/k3s/registries.yaml — restart k3s after writing
mirrors:
  "aaiclick-registry:5000":
    endpoint:
      - "http://127.0.0.1:30500"
```

The long form, for a registry the chart does not deploy — the same wiring, set by hand:

```yaml
env:
  registry: my-registry:5000
buildkit:
  insecureRegistries: ["my-registry:5000"]
  networkPolicy:
    extraEgress:
      - to:
          - podSelector:
              matchLabels:
                app: my-registry
        ports:
          - port: 5000
```

Then the two image paths from Intent: `register-job --build` from git, and host build, push to `localhost:<nodePort>`, `register-job --image`. Multi-node: the same NodePort and mirror on every node; fine for dev.

# CI

`_helm-e2e-reusable.yaml` writes the mirror before k3s starts, installs with the flag on, then registers and runs a git-source `--build` job to completion and checks the registry holds its tag and the worker's cache probe finds it. `deploy/helm/check.sh` covers the renders, the explicit-override form included.

The compose e2e (`test_e2e/compose/`) gains the same git-source `--build` round trip against the stack's own `registry` and `buildkitd`, so far untested: the job completes and the registry holds its tag.

# Open

- The cache probe (`docker buildx imagetools inspect`, run in the worker) may speak HTTPS to a plain-HTTP registry and always miss, so every run rebuilds. The helm e2e checks it.
- Rootless buildkitd needs nested user namespaces: fine on GitHub runners, unchecked elsewhere.
