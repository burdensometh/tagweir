
# TagWeir

TagWeir preserves labels attached to physical release artifacts across an online read-source handoff. A collection owns a monotonic commit sequence. Each revision belongs to a named artifact, label and positive artifact version. An exact-version read returns the latest revision for that version. A current read uses the greatest artifact version, then its latest revision. A tombstone is returned as a revision with `deleted=true`. It supersedes the label at its version and can be inspected historically.

Each write returns the submitted revisions in commit order. A batch is atomic and may amend the same version multiple times. `expect_revision` compares the last revision of the exact artifact, label and version. Explicit zero requires an unseen version. An absent expectation permits an unconditional amendment. Retrying the same key and batch returns the original revisions. Reusing a key for another batch is a conflict. A write receipt can be checked after an interrupted response.

A mislabeled current value can be restored to a specific historical revision, or removed by restoring a historical tombstone. A restore appends a new revision in the `restore` category that copies the basis revision's value and tombstone flag and records both the superseded label head (`previous`) and the source revision (`basis`); nothing in history is overwritten, so the older revisions and every earlier receive record remain queryable. The command carries the label head observed when it was prepared as `expected_head`: if another write advanced that head in the meantime the restore returns a conflict rather than covering the newer write. Restores are idempotent on their key like ordinary writes, and the dedicated restore receipt always names its basis. A restore is an operator action that does not enter the outbox, so it is never published and cannot be republished by a retry or redrive; delivery and receipt watermarks are left untouched. When mirroring is active the restore is applied to the projection in the same transaction.

The initial read source is the original PostgreSQL ledger. Starting backfill freezes the old tail and activates synchronous mirroring beyond it in the same write transactions. The backfill worker copies historical pages into the projection in bounded transactions. Each committed page has a sequence-range witness and a digest of its source revisions. Applying a historical revision cannot lower the current head. An operator may pause and step the job without stopping writers. Two distinct operator names record a read-source change. Approval checks the requested route epoch, committed coverage and the proposal's publication watermark. A second approved proposal can restore legacy reads. PostgreSQL holds both stores in this baseline and gives them a single transaction boundary for live writes.

The original write transaction records a stable event identity and its category at the time of commit. An amendment of a lower artifact version is historical, including one arriving while a newer label is already being served. RabbitMQ transports original events at least once. The subscriber persists an inbox before acknowledging the delivery. A subscription gets one durable receipt per eligible event. A cursor advances over the full processed range, including filtered events. Replaying a confirmed RabbitMQ event reuses its original identity. Backfill leaves publication and previously recorded effects alone.

## Run the topology

Use Docker Engine with Compose v2 from this directory. PostgreSQL, RabbitMQ, API, subscriber, publisher and backfill each run as separate services. The optional verification writers have independent processes and connections, and the controller lives in a separate Python container.

```sh
export COMPOSE_PROJECT_NAME=tagweir-dev
export TAGWEIR_SUBNET=10.242.146.0/27
sh verify/topology.sh up
docker compose run --rm --no-deps operator health
```

Choose an unused subnet before startup. The bridge is internal and the example publishes no ports. A Compose override can replace the IPAM subnet and expose the API if needed. Compose examples use synthetic credentials. Override database and AMQP URLs together with the matching service credentials when using different values. Control and write endpoints accept a separately configured bearer token, and the recorded requester and reviewer names describe the synthetic operator identities. Set a stable secret cursor key and enforce read access at the deployment boundary when operating outside this isolated topology.

Set `TAGWEIR_GO_IMAGE`, `TAGWEIR_PG_IMAGE`, `TAGWEIR_RABBIT_IMAGE` and `TAGWEIR_CHECK_IMAGE` to choose pinned images. `TAGWEIR_MODULE_PROXY` can direct the build to a compatible module proxy, and `TAGWEIR_IMAGE` names the local app image. The builder and Go dependencies are versioned. The runtime image is built from scratch. `TAGWEIR_BACKFILL_INTERVAL` controls worker scheduling. The API remains live across route changes, and worker containers may be restarted against their durable volumes.

## HTTP semantics

Use JSON bodies for commands and query parameters for reads. Identifiers are lowercase with digits, dots, dashes or underscores. Each route in the table after the first is relative to `/v1/collections/{collection}`.

| Method and path | Contract |
| --- | --- |
| `POST /v1/collections` | Register `id` and `title`. |
| `GET /` | Collection, active source, ledger tail and delivery watermarks. |
| `POST /artifacts` | Register `id` and `description`. |
| `POST /revisions` | Write `key`, `author` and an ordered `changes` array. Each change carries `artifact`, `label`, `version`, value or tombstone, and optional expectation. |
| `GET /write-receipts/{key}` | Resolve the original committed response by write key. |
| `POST /restores` | Operator-only. Re-establish a label's current value from a historical revision (`basis_revision`), or delete it by restoring a tombstone. Carries an idempotent `key`, `author`, `artifact`, `label` and an optimistic `expected_head`. |
| `GET /restore-receipts/{key}` | Resolve a committed restore, including the new revision and the basis revision it was copied from. |
| `GET /artifacts/{artifact}/labels/{label}` | Current by default. Add `version` for an exact version and `through` for a past cut. |
| `GET /artifacts/{artifact}/labels` | Paged label inventory. Supports prefix and `deleted=true`, with a continuation bound to the original source and time cut. |
| `GET /artifacts/{artifact}/labels/{label}/versions` | Descending version groups with revision counts and endpoints. Supply `before` and the returned `through` to continue a fixed inventory. |
| `POST /lookup` | Read ordered `items` in one view with optional `through`. Absent labels have a null revision. |
| `GET /history` and `GET /export` | Sequence-ordered history with optional artifact, label, version, after, through and limit. Follow `cursor` alone for a stable page. Exports stream typed NDJSON records and end with a count. Require the completion record before accepting an export. |
| `POST /backfill` | Start with `page_size` and optional `paused`. |
| `POST /backfill/pause`, `/resume`, `/step` | Control the worker. Manual steps require a paused job. |
| `GET /backfill`, `/backfill/witnesses`, `/backfill/coverage` | Read committed progress, page receipts and historical versus live mirror coverage. |
| `POST /routes` | Propose `id`, `expected_epoch`, `destination`, `requester` and `reason`. |
| `POST /proposals/{id}/approve` or `/withdraw` | Record a decision by `actor`. A behind response allows a later retry. |
| `GET /routes` and `GET /proposals` | Read route epochs or recorded decisions. |
| `GET /position` and `GET /watch` | Read a coherent tail, epoch and delivery position with an optional bounded wait, or stream bounded position updates. |
| `GET /comparison` and `GET /integrity` | Independently inspect projected content or durable ledger, route and delivery invariants. Comparisons accept a fixed sequence range. |
| `POST /subscriptions` | Create a subscription with `id`, optional `artifact_prefix`, `label`, `after`, and mode `all` or `current`. Without `after` the start is the collection tail at registration. |
| `POST /subscriptions/{id}/pause` or `/resume` | Control materialized receipts while durable intake continues. |
| `GET /subscriptions/{id}/receipts` and `/audit` | Read stable effects and compare them to eligible original events at a completed cut. |
| `GET /delivery` and `/delivery/report` | Read publish and receive watermarks, gap statistics and subscriber lag. |
| `GET /events/{seq}` | Inspect the original envelope alongside confirmation, receipt and watermark status. |

For a confirmed past revision, an operator can re-enqueue the stable event with `docker compose run --rm --no-deps operator redrive -collection <id> -seq <n>`. The public Go client supports `position`, `export` and paced `load` from a container with the API's network.

## Baseline checks

With a fresh Compose project name and unused IPAM subnet, run `sh verify/topology.sh verify`. The build runs the Go tests. The external controller seeds more than one page of history, then starts two independent writers. The broker CLI observes a real delivery backlog before the subscriber starts. The controller checks version races, expected failures, a fixed history window, backfill progress, cutover, rollback and subscription receipt cardinality. PostgreSQL is queried directly at the end, and the runtime compares API container and process identity across the whole scenario. The command leaves services and logs available for inspection. Run `sh verify/topology.sh down` for the selected disposable project after saving evidence.
