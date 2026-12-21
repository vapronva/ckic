# CKIC

> Amateur Kubernetes operator that runs a dedicated [Caddy](https://caddyserver.com) instance on every selected node and keeps each instance's configuration continuously in sync.

## Operating

Run CKIC in a dedicated namespace. The manager owns the `caddy-<node>` Deployments, load balancer Services and pre-pull pods there, and a foreign object under one of those names is overwritten or stalls that node. \
The chart defaults are my cluster's, with PowerDNS for ACME and volume claims that already exist, so override `config` and `caddyConfig`.

A labelled external ConfigMap from any namespace is merged into every Caddy's configuration unless `config.external.allowNamespaces` narrows the set. \
The admin API on TCP 2019 and, during host-network updates, 2020 can replace the whole configuration. Set `config.caddyAdminOriginKey` and restrict both ports to the manager and kubelet probes. \
The manager reverts edits to the boot ConfigMap, and a rejected configuration has to be fixed in the ConfigMap it came from.

## Host-network image updates

- Overlap needs no switch. On an image change the pre-pull runs `caddy version` with `CKIC_PREPULL=1`; a `ckic-v1` termination message selects overlap, also for the first update from an older image. Any other image, or `config.prePullImage` off, gets `Recreate`. A template-only change keeps the Deployment's strategy.
- Per node, the new pod starts admin-only on the other admin port (2019 or 2020), CKIC loads the configuration, and after five seconds of readiness Kubernetes retires the old pod, which has up to one hour to exit, but a third generation waits for a free port.
- Both pods mount the same volumes and share `/opt/cmld/caddy/drain`; the traffic ports are Caddy's alone.
- The base Caddyfile keeps `admin :2019`, its enforced origin and `http_port 80`.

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
