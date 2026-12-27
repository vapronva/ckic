# CKIC

> Amateur Kubernetes ingress that runs [Caddy](https://caddyserver.com) on every selected node, keeps its configuration in sync and replaces it without refusing a connection.

## Operating

Run CKIC in a dedicated namespace, because its pods read and write every Secret there, and override `caddy` and `caddyConfig`, whose defaults are my cluster's.

The `Caddyfile` of every ConfigMap labelled `ckic.cmld.ru/aggregate=true` is merged into every Caddy's configuration, and a change that Caddy rejects is left out and reported as an Event. \
An update starts the new pod beside the old one, which gets up to an hour to finish its connections; only the `master-streams` image of [zerossl-caddy](https://git.horse/oss-images/zerossl-caddy) keeps HTTP/3 through it.

## Technical Structure

```mermaid
flowchart LR
    ConfigMaps[("<b>base</b> + <b>labelled</b><br/><code>ConfigMap</code>s")]
    Secrets[("certificates + locks<br/><code>Secret</code>s")]
    Events["<b>Events</b><br/>rejected changes"]
    Clients(["<b>Clients</b>"])
    subgraph Node["<b>Every selected node</b>"]
        direction LR
        subgraph New["<b>Pod</b>"]
            direction TB
            Agent["<b><code>ckic</code></b> (PID 1)<br/>merge + load + restart a dead or frozen Caddy<br/>holds copies of the listening sockets"]
            Caddy["<b>Caddy</b>"]
            Agent -->|"<code>/run/ckic/admin.sock</code>"| Caddy
        end
        Old["<b>Old pod</b>, only during an update<br/>finishes its connections"]
        Ports{{"<b>shared ports</b> (host network)<br/><code>SO_REUSEPORT</code> + <code>tcp_migrate_req</code>"}}
        Ports --> Caddy
        Ports -.->|"until it hands over"| Old
    end
    ConfigMaps -->|"watched"| Agent
    Agent -->|"report"| Events
    Caddy <-->|"<code>storage kubernetes</code>"| Secrets
    Clients -->|"host network or one<br/><code>LoadBalancer</code> Service"| Ports
```
