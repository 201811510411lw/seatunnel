# Per-table metrics on Flink

The Flink adapter exposes real per-table source metrics and Paimon writer metrics through
Flink's native metrics REST endpoints. It reuses the Zeta naming convention; the Zeta
`/job-info` endpoint is not part of this adapter.

## Names and discovery

List `/jobs/{job}/vertices/{vertex}/subtasks/{subtask}/metrics`, then request the discovered
metric IDs using `?get=<URL-encoded-ids>`. Flink may prepend operator scope to each name.
Table names are catalog identities, not a distribution of vertex totals.

In the numeric names below, `<table>` is escaped losslessly: `%`, `.`, space, `,` and `:`
become `%25`, `%2E`, `%20`, `%2C` and `%3A`. For example, `db.orders` is exposed as
`SinkWriteCount#db%2Eorders`. Flink's metric query service otherwise replaces punctuation
with `_`, which would collide with a different table named `db_orders`. Discover and
URL-encode the full returned metric ID when querying; `%` in the ID must also be URL-encoded.
The JSON envelope always retains the original catalog identity.

| Boundary | Per-table suffixes |
| --- | --- |
| Source | `SourceReceivedCount#<table>`, `SourceReceivedBytes#<table>`, `SourceReceivedQPS#<table>`, `SourceReceivedBytesPerSeconds#<table>` |
| Paimon writer | `SinkWriteCount#<table>`, `SinkWriteBytes#<table>`, `SinkWriteQPS#<table>`, `SinkWriteBytesPerSeconds#<table>` |
| Paimon target commit | `SinkCommittedCount#<table>`, `SinkCommittedBytes#<table>`, `SinkCommittedQPS#<table>`, `SinkCommittedBytesPerSeconds#<table>` |

Numeric gauges are registered with Flink's metric group, so counters do not rely on
end-of-job accumulators. Count is the number of successfully emitted or written row events,
including update-before/delete events; it is not the number of rows currently stored.
All counters and rates belong to the current execution attempt. Rates follow SeaTunnel's
`ThreadSafeQPSMeter`: events per second averaged since meter creation, rather than a sliding
window or a sampling delta. Known idle tables start at zero. Unknown values are reported as
`null`, including unsupported commit metrics; consumers must never convert them to zero.

Source identities come from `SeaTunnelSource.getProducedCatalogTables()` and are captured
before invoking downstream operators. Paimon identities come from the actual target writer
catalog, after target renaming/routing. Internal writers for the same target are summed only
when every contributor is available. Asynchronous enqueueing is not a successful target write.
Schema-change and flush control events do not contribute to data counters.

## Byte estimates

`SEATUNNEL_ROW_SIZE_V1` uses the `SeaTunnelRow.getBytesSize()` estimator through its shared
`getBytesSizeChecked()` path on a fresh row copy at the measured boundary. The checked path
detects arithmetic overflow, including positive `int` wraparound in nested values, without
changing the legacy estimator or adding serialized fields. It avoids reusing a cached size after an
in-place transform. For example, an integer contributes 4 and a string contributes its Java
character length. These values estimate row fields; they are not UTF-8 payload sizes, network
traffic, binlog bytes or Paimon file sizes. Unsupported values retain the estimator's existing
behavior. An exception, negative estimate or overflow makes bytes and BPS unavailable while
preserving row counts.

This replaces the earlier experimental `CANONICAL_ROW_PAYLOAD_V1` encoding. Consumers that
validate that old semantics must be updated before deploying this runtime; byte totals and
rate baselines from the two encodings cannot be combined.

## Commit evidence and recovery

Successful `prepareCommit` seals the cumulative attempt-local writer counts against the
Paimon commit identifier. Only an actual snapshot of the same target table, branch and
commit user covering that identifier confirms those counts. Flink checkpoint completion
or a local committer callback alone is insufficient. Snapshot reads run asynchronously on
a bounded executor; metric scrapes perform no storage I/O.

Successful prepares trigger an immediate proof refresh and start a five-second background
refresh until the writer closes or evidence becomes invalid. The timer only submits work to
the bounded reader pool and performs no storage I/O itself. Proof older than 30 seconds,
failed reads, wrong users, regressing identifiers or an exhausted observation backlog make
only the commit domain unavailable. Successful repeated proof and commit retries are
idempotent, including committed rates. Empty prepares with unchanged counts do not consume
backlog slots because Paimon may omit empty snapshots.

The routed Flink global committer commits complete writer batches in identifier order.
A later completed checkpoint may cover an older batch whose checkpoint did not complete;
its events must not be discarded by copying Zeta's abort bookkeeping. Restored pending
files are excluded from a new attempt's metrics. No metric counters are added to checkpoint
state, serializers, or operator UIDs, and no lifetime total across restarts is promised.

Before reopening the restored writer, recovery waits for a snapshot from the restored commit
user covering the required checkpoint. The wait uses Paimon's `commit.timeout`, including
its unbounded default, and remains interruptible. Missing proof fails closed when an explicit
timeout expires; an unrelated short timeout must not interrupt ordered multi-table recovery.

## Identity and completeness

Each source/writer subtask exposes its table catalog in one or more JSON gauges with protocol
`version: 2`. A single gauge uses `chronoforgeTableMetrics`. When the catalog needs multiple
gauges, the names use zero-based indices such as `chronoforgeTableMetrics__0_of_3`.
Each gauge contains `jobId`, `subtaskIndex`, `attemptNumber`, `sampledAt`,
`complete`, `truncated` and `tables`; each table includes direction, rows, bytes,
`byteSemantics`, processing rates and optional committed metrics/proof time. Job/subtask/
attempt identity is captured when the gauge is registered; `sampledAt` is refreshed on
evaluation. A successful HTTP request alone does not prove a fresh attempt.

Consumers must collect every gauge shard for each expected source/writer subtask, with
matching identities, complete coverage and no duplicate tables. Every shard carries its own
sampling time. Consumers must reject missing or stale samples and reset rate baselines on
attempt or byte-semantics changes. Native numeric samples and
JSON samples are not an atomic cross-operator snapshot. Use the JSON envelope to establish
identity and completeness rather than treating individual scalar reads as sufficient proof.

The same source metric context also supports `chronoforgeCdcDelay` protocol `version: 1`.
It retains independent payloads and failure fields while applying the same attempt identity
and evaluation-time `sampledAt` binding. MySQL delay describes the last incremental DML
event at the deserialization-return boundary; it does not measure target commit delay.

Each table identity can contain up to 512 Java characters. The sorted catalog is partitioned
at registration using the maximum serialized sizes of counters and rates plus space for
attempt and time fields. Each JSON value fits in 60,000 modified UTF-8 bytes. Subtasks
register native per-table numeric gauges when their catalog needs at most 800 such gauges.
Missing catalogs, unsupported writers, unknown row identities, catalog changes, count
overflow or truncated payloads fail closed. A byte overflow only hides bytes/BPS; missing
commit evidence only hides committed values. Other sink connectors need a real target
identity and success-boundary provider before they can supply table metrics.

## Local validation

Use JDK 8. The affected API, Flink common and Paimon module suites cover numeric/JSON
consistency, real Flink REST registration, real Paimon commits and retries, restored-pending
exclusion, source mutation/failed writes, multi-writer aggregation and bounded failure paths.
The REST MiniCluster test uses the actual routed Flink recovery sink and Paimon global
committer, with checkpoints enabled, and waits for both numeric and JSON commit evidence.
MiniCluster tests do not replace a deployed CDC/savepoint recovery acceptance run.
