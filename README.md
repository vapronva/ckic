# CKIC

> Amateur Kubernetes operator that runs a dedicated [Caddy](https://caddyserver.com) instance on every selected node and keeps each instance's configuration continuously in sync.

## Operating

Run CKIC in a dedicated namespace: a `--takeover` Caddy, and the `default` service account while the seed hook runs, can read and write every Secret in it. The chart runs Caddy as one DaemonSet, and the manager merges, pushes and mirrors its configuration. \
The chart defaults are my cluster's, with PowerDNS for ACME and volume claims that already exist, so override `config` and `caddyConfig`.

A labelled external ConfigMap from any other namespace is merged into every Caddy's configuration unless `config.external.allowNamespaces` narrows the set. \
The admin API on TCP 2019 can replace the whole configuration. Set `config.caddyAdminOriginKey` and restrict the port to the manager and, without takeover, the kubelet's startup probe. \
The manager reverts edits to the boot ConfigMap, and a rejected configuration has to be fixed in the ConfigMap it came from.

## Replacing Caddy

With `config.useHostNetwork` and `-streams` in `config.caddyImage`, pods run `caddy run --takeover /run/caddy`: a new pod takes over the old one's listeners and configuration, and the old one gets an hour to drain, so install without `--wait` or `--atomic`. Certificates then live in Secrets, which a Helm hook first seeds from an existing `config.dataVolumePVC`. Any other pair of pods only overlaps, and the old one's connections end with it. Per-node Deployments and Services from before 0.46 are removed once the node's DaemonSet pod is ready.

## Technical Structure

```mermaid
flowchart LR
    subgraph Chart["<b>Helm chart</b>"]
        Caddy["<b>Caddy</b><br/>DaemonSet on labelled nodes"]
        Base[("<b>base</b><br/><code>ConfigMap</code>")]
    end
    subgraph Manager["<b><code>ckic-manager</code></b> (leader only)"]
        Aggregator["<b><code>pkg/aggregator</code></b><br/>merge base + external <code>Caddyfile</code>s"]
        Controller["<b><code>pkg/controller</code></b><br/>push once per change and container, retry with backoff"]
        Admin["<b><code>pkg/caddy</code></b><br/>adapt, check the admin endpoint, load"]
    end
    Externals[("<b>external</b><br/>labelled <code>ConfigMap</code>s")]
    Mirror[("<b>accepted boot config</b><br/><code>ConfigMap</code>")]
    Base --> Aggregator
    Externals --> Aggregator
    Aggregator --> Controller --> Admin -->|"pod IP, TCP 2019"| Caddy
    Controller -->|"after a successful load"| Mirror -.->|"cold start"| Caddy
```
