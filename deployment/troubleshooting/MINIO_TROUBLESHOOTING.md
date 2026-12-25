# MinIO Troubleshooting (demo / dev)

**Symptom:** the app can't connect to object storage; uploads/downloads fail;
`http://minio.copodev.cyverseuk.org` returns **503**; COPO surfaces it as an S3
connection error.

This has recurred multiple times on the demo/dev swarm (`ei-copo-demo-*`). The
**root cause is the distributed MinIO design**, and the **recommended durable fix
is to run demo/dev MinIO single-node**. Don't go down the firewall rabbit hole
first — see below.

> **Deployment status (2026-09-02):** **production is now single-node** and is no
> longer affected by anything in this document — see
> [`MINIO_SINGLE_NODE_MIGRATION.md`](MINIO_SINGLE_NODE_MIGRATION.md).
> **Demo/dev is still distributed** (`copo.compose.yaml`) and still exposed to
> every failure mode described here. The "TL;DR fix" below is a change to make on
> demo when this recurs, not the current state.

---

## TL;DR fix

Reconfigure demo MinIO to single-node, pinned to one node, and wipe the old
volumes (their distributed `format.json` is incompatible with single-node).

In `deployment/copo.compose.yaml`:

```yaml
# x-minio-common anchor — command:
command: server --console-address ":9001" /data1 /data2   # NOT http://minio-{1...2}/data{1...2}

# minio service:
minio:
  <<: *minio-common
  hostname: minio                                          # NOT minio-{{.Task.Slot}}
  volumes:
    - minio-data1:/data1
    - minio-data2:/data2
  deploy:
    replicas: 1                                            # NOT 2
    endpoint_mode: dnsrr
    placement:
      constraints:
        - "node.hostname==ei-copo-demo-service"            # pin to ONE node
    restart_policy:
      condition: any
```

Deploy:

```bash
docker service rm copo_minio                               # detach volumes
# ON ei-copo-demo-service:
docker volume rm copo_minio-data1 copo_minio-data2         # wipe old distributed format (loses demo objects)
docker stack deploy -c deployment/copo.compose.yaml copo   # use the host's actual deploy file/tags
```

Verify:

```bash
curl -s -o /dev/null -w "%{http_code}\n" http://minio.copodev.cyverseuk.org/minio/health/live   # 200 = healthy
curl -s -o /dev/null -w "%{http_code}\n" http://minio.copodev.cyverseuk.org                      # 403 = healthy (unauth S3, correct)
```

`200` on `health/live` and `403` on root = working. `503` = still broken.

---

## Why this happens (root cause)

Demo/dev MinIO was deployed **distributed**:
`server ... http://minio-{1...2}/data{1...2}`, `hostname: minio-{{.Task.Slot}}`,
`replicas: 2`, with **node-local** named volumes `minio-data1/2`.

Two independent fragilities, both triggered by a redeploy/reschedule:

1. **Overlay network state corruption.** When a MinIO task thrashes across nodes
   during a deploy, the `copo_backend` overlay's VTEP/FDB entries go stale. Peers
   then fail to connect (`grid ... i/o timeout`, `drive not found`). This state
   lives in the **swarm network DB (manager raft)**, so a daemon restart does
   **not** clear it.

2. **Drive-ordering mismatch.** Slots are assigned by Swarm
   (`hostname: minio-{{.Task.Slot}}`) but volumes are node-local with identity
   stamped in each drive's `format.json`. If a reschedule puts slot 1 on a
   different node than its volumes, MinIO reports
   `unexpected drive ordering on pool ... expected at (drive=Nth)` and refuses to
   assemble the pool (`Waiting for a minimum of 2 drives to come online`).

Single-node removes peers, quorum, and cross-node drive ordering entirely — none
of the above can happen.

---

## Diagnosis chain (if you want to confirm before fixing)

1. **Health check** — fast 503 (not a timeout) means the host is reachable but
   MinIO has no quorum:
   ```bash
   curl -s -o /dev/null -w "%{http_code} connect=%{time_connect}s\n" http://minio.copodev.cyverseuk.org
   ```

2. **MinIO logs** — what's the actual error?
   ```bash
   docker service logs copo_minio --tail 60 --no-trunc
   ```
   - `i/o timeout` / `drive not found` → peers can't talk (network state).
   - `unexpected drive ordering` / `Waiting for ... drives to come online` →
     slot↔node/volume mismatch.

3. **Are the nodes/placement healthy?** (rules out a down node / missing label)
   ```bash
   docker service ps copo_minio --no-trunc
   docker node ls
   docker node ls -q | xargs docker node inspect \
     -f '{{ .Description.Hostname }} | {{ .Spec.Labels }} | {{ .Spec.Availability }}'
   ```

4. **Is it the overlay or the underlay/firewall?** Decisive test — a *fresh*
   overlay between the same two nodes. If this pings fine, the wire/firewall is
   NOT the problem (don't touch firewall rules):
   ```bash
   docker network create -d overlay --attachable nettest
   docker service create --name nta --network nettest --endpoint-mode dnsrr \
     --constraint 'node.hostname==ei-copo-demo-frontend' nicolaka/netshoot sleep 3600
   docker service create --name ntb --network nettest --endpoint-mode dnsrr \
     --constraint 'node.hostname==ei-copo-demo-service'  nicolaka/netshoot sleep 3600
   sleep 8
   # ON ei-copo-demo-frontend (docker exec is node-local):
   docker exec $(docker ps -qf name=nta) ping -c3 ntb
   # cleanup (on a manager):
   docker service rm nta ntb && docker network rm nettest
   ```

---

## Things that DON'T fix it (tried, failed)

- `docker service update --force copo_minio` — doesn't rebuild network state.
- `systemctl restart docker` on the workers — overlay state is in the swarm
  network DB, not the local daemon; it re-syncs the stale state.
- Opening firewall ports (4789/udp, 7946) — the underlay was never blocked here;
  the fresh-overlay ping test confirms it.

---

## MinIO won't start after a deploy — check the node label first

Symptom: after `docker stack deploy`, `copo_minio` never comes up. `docker
service ls` shows `0/1`, scaling it does nothing, and the COPO Data files page
fails because it cannot reach S3. **This is a placement problem, not a MinIO
problem** — look here before any of the quorum diagnosis below.

MinIO is placed by node label (CD-220):

```yaml
      placement:
        max_replicas_per_node: 1
        constraints:
          - 'node.labels.minio-service==true'
```

It used to be `node.hostname==…`. That could never work in this file:
**`copo.compose.yaml` is used by both demo and dev**, so a hostname from one
cluster matches no node in the other, and the service simply has nowhere to run.

The trade-off is that the compose file no longer pins MinIO to the node holding
its drives — the label does, and the label is swarm state that no code review
can see. Two ways it goes wrong:

- **Label on no node** → nothing matches, service never starts (the CD-220
  symptom above).
- **Label on more than one node** → placement becomes a coin flip on every
  restart, and MinIO can come up on a node where `minio-sn-data1/2` don't exist.
  `max_replicas_per_node: 1` does not help: with `replicas: 1` it stops two
  copies on one node, not the single copy on the wrong node.

**Check, on the cluster's manager:**

```bash
docker node ls -q | xargs docker node inspect \
  -f '{{.Description.Hostname}} {{.Spec.Labels}}'
docker service ps copo_minio --format '{{.Name}} {{.Node}} {{.CurrentState}}'
```

Exactly one node should have `minio-service:true`, and it must be where the
drives are:

| Cluster | Manager | Node that must carry `minio-service` |
|---|---|---|
| demo | `ei-copo-demo-sm.cyverseuk.org` | `ei-copo-demo-frontend` |
| dev | `ei-copo-dev-sm.cyverseuk.org` | `ei-copo-dev-frontend` |
| prod | `ei-copo-prod-sm.cyverseuk.org` | `ei-copo-prod-service` |

Prod's is the **opposite** node from demo's and dev's.

**Fix**, on that cluster's manager:

```bash
docker node update --label-rm minio-service <wrong-node>
docker node update --label-add minio-service=true <right-node>
```

Removing a label does not relocate a running service, so this is zero-downtime
provided you are not changing the node MinIO is currently on. Verified across
all three clusters on 2026-09-07 — see
[`MINIO_SINGLE_NODE_MIGRATION.md`](MINIO_SINGLE_NODE_MIGRATION.md).

---

## Notes

- **App config:** the app reaches MinIO via `ECS_ENDPOINT` (internal) and
  `ECS_ENDPOINT_EXTERNAL` (used for presigned URLs — must be browser-reachable;
  signed with SigV4 so the host can't be swapped after signing). See
  `common/s3/s3_connection.py`. Endpoints per environment are in the
  `copo.compose*.yaml` files.
- **Deploy drift:** the live demo has run image tags ahead of what the repo
  compose pins (e.g. `copo-new-web:v3.2.1.3` live vs `v3.2.0.1` in repo). When
  redeploying, use the tag you actually want live so you don't downgrade the app.
- **Production is single-node as of 2026-09-02** — migrated with its data intact.
  This document's failure modes **no longer apply to prod**; there is no peer and
  no cross-node quorum there. See
  [`MINIO_SINGLE_NODE_MIGRATION.md`](MINIO_SINGLE_NODE_MIGRATION.md) for what was
  done and how to roll back.
- **Demo/dev is still distributed and still fragile.** Everything above applies
  to it unchanged. If it recurs there, the TL;DR wipe is the fast fix (demo
  objects are expendable); the production migration doc is the template if the
  data ever needs preserving.
- The TL;DR wipe-the-volumes fix above is safe for **demo/dev only**, where losing
  objects is acceptable. Never apply it to production.
