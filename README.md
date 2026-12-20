# CKIC

> Amateur Kubernetes operator that runs a dedicated [Caddy](https://caddyserver.com) instance on every selected node and keeps each instance's configuration continuously in sync.

## Operating

Run CKIC in a dedicated namespace. The manager owns the `caddy-<node>` Deployments, load balancer Services and pre-pull pods there, and a foreign object under one of those names is overwritten or stalls that node. \
The chart defaults are my cluster's, with PowerDNS for ACME and volume claims that already exist, so override `config` and `caddyConfig`.

A labelled external ConfigMap from any namespace is merged into every Caddy's configuration unless `config.external.allowNamespaces` narrows the set. \
The admin API on TCP 2019 and, during host-network updates, 2020 can replace the whole configuration. Set `config.caddyAdminOriginKey` and restrict both ports to the manager and kubelet probes. \
The manager reverts edits to the boot ConfigMap, and a rejected configuration has to be fixed in the ConfigMap it came from.

## Host-network image updates

Host networking overlaps compatible Linux Caddy images on its own. The default pre-pull runs `caddy version` with `CKIC_PREPULL=1` when the image changes. A successful `ckic-v1` termination message selects overlap, including the first update from an older image, and the Deployment keeps it for later template changes. Legacy images keep `Recreate`, and so does a template change that leaves the image of a `Recreate` Deployment alone. With `config.prePullImage` off there is no capability check, so changing images uses `Recreate`. Pin immutable image digests.

A new pod reserves only the other admin port. Reserve the public traffic ports for Caddy on each node and allow two pods on the node to mount the same volumes. The pods share `/opt/cmld/caddy/drain` on the node. Keep `admin :2019`, its enforced origin and `http_port 80` in the base Caddyfile. Compatible Caddy pins its own admin port and validates the origin when CKIC posts the merged Caddyfile. Rotate the origin separately from access changes because an old generation rejects the new origin.

The replacement starts admin-only alongside a predecessor, waits for a successful configuration load, then needs five seconds of readiness before Kubernetes retires the old pod. Kubernetes gives a retiring pod up to one hour to exit. The liveness probe stays independent of configuration loads. Later nodes can proceed as soon as their predecessor node has a ready replacement. A third generation on the same node waits for an admin port. Older servers cannot preserve every existing session on their first replacement.

For host networking, scrape `GET /metrics` on the health listener at port 8170. It uses the same Prometheus registry and wire format as the admin API. Access requires a private or shared address and a single matching manager Origin. The listener follows the same handover as user traffic. The two rotating management ports are unsuitable as permanent scrape targets.

A cold start uses the accepted boot snapshot. Compatible pods mount the full ConfigMap so a container restart can pick up a new projection. When the merged file exceeds 1 MiB, CKIC sends it only to compatible pods. During a mixed rollout the boot ConfigMap retains the previous plaintext configuration until the Deployments and active pods on every selected node can read `Caddyfile.gz`, including on cordoned or temporarily unavailable nodes. CKIC then publishes the compressed file alongside a minimal bootstrap. The combined snapshot must fit the Kubernetes ConfigMap limit. Once a configuration over 1 MiB has been loaded, CKIC holds every rollout while one of them would move a node to a template that cannot read the compressed file (an older image, pre-pull turned off, or host networking turned off), and says so in its log. Shrink the configuration below 1 MiB first. The controller and boot loader cap the expanded file at 100 MiB.

## Technical Structure

```mermaid
flowchart LR
    subgraph Manager["<b><code>ckic-manager</code></b>"]
        direction TB
        Entry["<b><code>cmd/manager</code></b><br/>CLI flags + leader election + health probes"]
        subgraph Ctrl["<b><code>pkg/controller</code></b>"]
            direction TB
            Informers["<b>Informers</b><br/>nodes + <code>ConfigMap</code>s + <code>Deployment</code>s + <code>Pod</code>s + <code>Service</code>s"]
            Reconciler["<b>Workqueue</b> + <b>reconciler</b><br/>server-side apply + push dedup + retry-with-backoff"]
        end
        Aggregator["<b><code>pkg/aggregator</code></b><br/>merge base + external <code>Caddyfile</code>s"]
        subgraph CaddyPkg["<b><code>pkg/caddy</code></b>"]
            direction TB
            Deployer["<b>Deployer</b><br/>SSA <code>Deployment</code> and <code>Service</code><br/>prepull everywhere, then roll one node at a time<br/>cordoned and NotReady nodes wait"]
            Admin["<b>Admin client</b><br/>load Caddyfile (<code>/load</code>)<br/>adapt and validate first on legacy servers"]
        end
        Entry -->|"run <i>(leader only)</i>"| Reconciler
        Informers -->|"enqueue node and boot-snapshot keys"| Reconciler
        Informers -->|"base and external fragments"| Aggregator
        Aggregator -->|"merged <code>Caddyfile</code>"| Reconciler
        Reconciler -->|"per managed node"| Deployer
        Reconciler -->|"push merged config"| Admin
    end
    subgraph Cluster["<b>Kubernetes cluster</b>"]
        direction TB
        K8s["<b>Kubernetes API</b>"]
        ConfigMaps[("<b>base</b> + <b>external</b><br/><code>ConfigMap</code>s")]
        MirrorCM[("<b>accepted boot config</b><br/><code>ConfigMap</code>")]
        Instances["<b>Caddy instances</b><br/>one <code>Deployment</code> per labelled node"]
        LB["<b>LoadBalancer</b><br/><code>none</code> / <code>cilium</code> / <code>shared</code>"]
    end
    Informers <-->|"watch nodes and managed objects"| K8s
    ConfigMaps -->|"watched"| Informers
    Aggregator -->|"publish after successful load"| MirrorCM
    Deployer -->|"apply objects (SSA)"| K8s
    K8s -->|"schedules"| Instances
    MirrorCM -.->|"mounted at boot"| Instances
    Admin -->|"push via pod IP"| Instances
    Deployer -.-> LB
    LB -->|"traffic"| Instances
```
