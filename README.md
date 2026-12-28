# cluster-kit

Shared Aeron Cluster machinery for the two Open Exchange engines: the matching
engine ([openexch/match](https://github.com/openexch/match)) and the order and
ledger core ([openexch/core](https://github.com/openexch/core)). Java 21,
one jar, no engine code.

Status: prerelease, see the [releases page](https://github.com/openexch/cluster-kit/releases). Not for production.

User documentation: https://openexchange.dev/docs

## Where it fits in v1

Both engines are replicated state machines on Aeron Cluster. Their state
machines differ (an order book, a ledger), but the machinery around them is the
same: authenticate sessions, take and verify snapshots, reclaim the log, report
health and readiness, stop the process cleanly. That machinery lives here once,
so a fix or feature added for one engine reaches the other as the same code.

The boundary is the state machine. Nothing in this repo knows what an order or
a balance is. Where the machinery needs an engine fact (its wire schema, its
auth policy, its image format), the engine passes it in.

## Packages

| Package | What it holds |
|---|---|
| `com.openexchange.cluster` | Snapshots and retention: `SnapshotCadence` (leader-side snapshot trigger, by log bytes with a timer floor), `SnapshotEnvelope` (magic, version, length, CRC32C around a snapshot payload), `SnapshotLayouts` (the snapshot layouts one build reads, the current and the previous one, and the layout it writes, picked by the recorded behaviour version), `WireCeiling` (the ingress wire gate: a frame above the recorded ceiling is dropped from its header before the jar range is consulted; the ceiling only rises; a jar below it stops), `SnapshotImageReader`, `SnapshotLogPruner`, `ArchiveHousekeeping`, `RetentionWatermark`, `ReaderRegistry`, `ClusterMemberPositions`, `StagingArchive`, `BundleCapture`. Archive boot: `ArchiveBoot` (record checksums, format marker, tail repair after a hard stop, host-restart verify and cut), `ArchiveDurability` (the four required durability settings), `ArchiveLossAck` (the host-restart loss flag and its acknowledgement). Node process: `EngineLifecycle`, `RepeatedErrorLog` (the first Aeron error of a kind in full, then one line with the count every 10 s), `QuorumWatchdog`, `NodeEndpoint` (`/health`, `/ready`, `/metrics`), `ExactGet` (every node route takes exactly its path and GET with no body, and no query unless it parses its own: 404, 405 with `Allow: GET`, 400), `UnknownSettings` (an environment variable or system property under a process's own prefixes that it does not read refuses the boot, exit 78, naming it), `NodeReadiness`, `ConsensusReadiness`, `ConsensusCommitObserver`, `StallMetrics` (Aeron's duty-cycle and snapshot-duration counters as `/metrics` series), `LogTimestamps` (one time format at the start of every log line). Wiring: `ClusterPorts` (UDP offsets 1..5 and the HTTP endpoint at offset 6), `ConsensusChannel` (the consensus term), `TimerPort`, `TermTimerId`. Driver and transport checks: `EmbeddedDriverDir` (refuses a live driver's directory, replaces a stale one), `SocketBufferProbe` (the kernel's grant of a socket buffer against the configured size). |
| `com.openexchange.cluster.auth` | Session authentication and authorisation shared by both engines: credentials, principals, key table, `ClusterAuthenticator`, `ClassAuthorisationService`. See [docs/auth.md](docs/auth.md). |
| `com.openexchange.cluster.journal` | Journal retention: `JournalRetention` (the one purge owner for a member's journal recordings: a record goes only when every registered reader has applied it), `JournalRetentionAgent` (its thread inside a member), `JournalReaders` and `JournalReaderTool` (the reader cursor files and the command that writes them), `JournalProfile` (what an engine tells the kit about one journal), `RecordingTail` (the last message of a recording, read without a replay that starts inside a frame), `JournalTail` (the end of a member's own journal, read by its engine) and `TailReadBudget` (how many bytes those reads may replay per window). See "Journal retention" below. |
| `com.openexchange.cluster.log` | `ClusterLogReader` (reads a committed cluster log without a cluster), `ReplayContainer`, `ShadowEngine` (the apply interface an engine implements), `SkipWindow`. |
| `com.openexchange.cluster.member` | The shadow mode of a cluster member: `ShadowRestore` (restores a member whose own snapshot is a stub from a shadow, the local log or a peer), `MemberShadowProducer` (a follower writes an image of its engine at the snapshot position), `MemberShadowHousekeeping` (the member's catalog, floor, retention, puller and attestation on the pruner thread), `SnapshotModeSettings` and `MemberShadowBoot` (settings and boot checks), `FullImageFallback` (full images while no pair of images arrives). An engine binds `MemberShadowEngine` and `RestorableEngine`. |
| `com.openexchange.cluster.replica` | The replica process: a non-member that follows the cluster through `ClusterBackup`, applies the log into its own engine instance and writes shadow images, with a trust check after every restore. See [docs/replica.md](docs/replica.md). |
| `com.openexchange.cluster.shadow` | Shadow images: a verified engine image at a log position written by a non-leader producer, plus the catalog, loader, floor and retention that use it. The follower producer's kit side: `ShadowProducerSettings`, `ProducerDesignation`, `ProducerWindowGuard`, `CrashedWriteSweep`, `WitnessAlarm`. See [docs/shadow.md](docs/shadow.md). |
| `com.openexchange.cluster.time` | `ClusterTime` (the unit of cluster time as one value: durations in ms converted into cluster units, saturating; buckets; conversions out to ms and µs), `ClusterTimeUnitSetting` (`CLUSTER_TIME_UNIT`, the consensus module's clock), `MicrosecondClusterClock` (the consensus module's clock in microseconds of the epoch). |
| `com.openexchange.cluster.testkit` | JUnit-free determinism harnesses the engines run in their own tests: `RunTwiceAssert`, `SnapshotSpliceRunner`, `ShadowEngineConformance`, `ShadowRestoreRunner`, `LogSpliceRunner` (restore at every SNAPSHOT action of a recorded log, equal image at every later action), `ClusterTimeLiteralScan` (a source scan that fails on a duration mixed into cluster time without `ClusterTime`), `FakeTimerService`, recorded-log fixtures. |

Readiness semantics are in [docs/readiness.md](docs/readiness.md); the replica's own `/ready` is in [docs/replica.md](docs/replica.md#readiness).

## Build and test

Requires JDK 21 and Maven. The HTTP isolation tests use Linux with
`/usr/bin/taskset`, procfs, sysfs and at least two physical cores. The test
launcher reserves the first available core for HTTP in the forked test JVM.
To supply your own split, set `NODE_HTTP_CPU_SET` and launch Maven on
separate cores as described in [CPU placement](docs/readiness.md#http-workers-and-cpu-placement).

```
mvn -B clean verify                          # compile and test against Aeron 1.54.3, Agrona 2.7.2
```

Run `make test` for the five-minute PR suite. The heavier scenarios listed in `.github/fast.excludes` run with `make full`, daily, manually and on PRs labelled `full-ci` before the next push. A push to main runs the quick suite and publishes nothing: a new version is published by the next green daily run, or at once by **CI → Run workflow** on `main`. A red daily run opens an issue, and the next green one closes it. The Aeron and Agrona versions in
`pom.xml` equal the versions both engines ship: the compiler copies Aeron codec
constants (message block lengths, the schema version) into the kit's classes, so
the kit is only correct on the Aeron it was compiled against. An Aeron bump moves
the kit, both engines and the C++ dependency lock together.

Every archive records with CRC-32C, and Agrona's CRC-32C needs
`--add-opens java.base/java.util.zip=ALL-UNNAMED` on JDK 21; the surefire
`argLine` passes it, and so must every launcher that runs an archive.

Test settings (system properties, defaults in brackets):

| Setting | Effect |
|---|---|
| `kit.pullrig.archive.threading` [`DEDICATED`] | archive threading mode of the pull test nodes; DEDICATED is the member's mode, `SHARED` hides the window between REPLICATE_END and a copy's recorded stop |
| `kit.test.pull.deadline.slack.ms` [`1500`] | how far past its deadline a startup pull may return in the deadline rows |
| `kit.test.pull.statistical` [`false`] | runs the statistical startup-pull control (`kit.test.pull.statistical.pulls` [`80`] pulls of 640 KB, none refused for an ACTIVE copy); not a CI row |

## Consuming it

```xml
<dependency>
  <groupId>com.openexchange</groupId>
  <artifactId>cluster-kit</artifactId>
  <version><!-- the version in pom.xml --></version>
</dependency>
```

- Published to GitHub Packages (`https://maven.pkg.github.com/openexch/cluster-kit`)
  from `main` only, and only when the version is not already published.
  Published versions are immutable. Reading from GitHub Packages needs a token
  with `read:packages`.
- Any change under `src/main` must bump `<version>` in `pom.xml`; a pull
  request that does not is rejected by CI.
- Aeron and Agrona are `provided` scope. Each engine brings and shades its own
  copy; this jar never adds a second one.
- Both engines must pin the same kit version.

## Configuration pointers

The kit reads only a few settings itself. Each is an environment variable or a
system property, and none has a default: a setting that is unset, malformed or
out of range refuses the start. A deploy value is the one the deploy files and
the kit's tests set, not a fallback.

| Setting | Read by | Required by, and the value |
|---|---|---|
| `NODE_HTTP_CPU_SET` / `-Dnode.http.cpu.set` | `NodeEndpoint` | Required for every member and replica endpoint. Linux CPU list on physical cores separate from the engine. [Deployment details](docs/readiness.md#http-workers-and-cpu-placement). |
| `CLUSTER_PORT_STRIDE` / `-Dcluster.port.stride` | `ClusterPorts` | Required by a member (`installMember`); every other process that derives ports reads it at that point. `0` when each member has its own address (one member per host), `100` when several members share a host. |
| `TRANSPORT_CONSENSUS_TERM_LENGTH` / `-Dtransport.consensus.term.length` | `ConsensusChannel` (both engines, the replica) | `1m`. The consensus channel's term; a power of two in [64k, 1g], anything else refuses the boot. Without it the channel took the driver's term (16m): 192 MB of `/dev/shm` per member of a three-member cluster. |
| `ENGINE_SHUTDOWN_TIMEOUT_MS` / `-Dengine.shutdown.timeout.ms` | `EngineLifecycle` | Required by every process (`install` and `installMember`). deploy value `4000` |
| `ENGINE_FATAL_EXIT_GRACE_MS` / `-Dengine.fatal.exit.grace.ms` | `EngineLifecycle` | Required by every process (`install` and `installMember`). deploy value `5000` |
| `TRANSPORT_EXTERNAL_DRIVER_TIMEOUT_MS` / `-Dtransport.external.driver.timeout.ms` | `EngineLifecycle` | Required by every process (`install` and `installMember`). deploy value `30000` |
| `ENGINE_QUORUM_WAIT_MS` / `-Dengine.quorum.wait.ms` | `EngineLifecycle`, `QuorumWatchdog` | Required by a member (`installMember`). deploy value `120000` |
| `ENGINE_REJOIN_WAIT_MS` / `-Dengine.rejoin.wait.ms` | `EngineLifecycle`, `RejoinWatchdog` | Required by a member (`installMember`). deploy value `60000`. After this process has known a leader, a stretch without a leader (election state INIT, CANVASS, NOMINATE, CANDIDATE_BALLOT or FOLLOWER_BALLOT) that lasts this long **while a quorum of members is reachable** logs one CRITICAL line and exits 1 for a supervised restart. A peer counts as reachable only once its consensus module has left startup recovery, so a peer still loading its snapshot (a restore that may take minutes) never starts this wait. Size it above the election timeouts. It must exceed `ENGINE_REJOIN_PEER_WINDOW_MS`, or the boot is refused. |
| `ENGINE_REJOIN_PEER_WINDOW_MS` / `-Dengine.rejoin.peer.window.ms` | `EngineLifecycle`, `RejoinWatchdog`, `PeerReachability` | Required by a member (`installMember`). deploy value `10000` (1000..600000). How long a gap in the evidence of a reachable quorum is bridged before the rejoin watchdog's clock is cleared, and, with one poll (1 s) on top, how long a follower may wait for the log image of a leader that is gone before it logs one CRITICAL line and exits 1. It must exceed the consensus module's leader heartbeat timeout, or the watchdogs refuse to arm (Aeron's default for that timeout is 10 s, so an engine that runs with this value sets a shorter one). Set it no shorter than the media driver's publication connection timeout; with an external driver, no shorter than its client liveness timeout plus that connection timeout. See [Rejoin and peer reachability](#rejoin-and-peer-reachability). |
| `ENGINE_LEADER_ELECT_WAIT_MS` / `-Dengine.leader.elect.wait.ms` | `EngineLifecycle`, `RejoinWatchdog` | Required by a member (`installMember`). deploy value `300000` (10000..3600000). How long a leader elect may stay in election state LEADER_LOG_REPLICATION or LEADER_READY, counted only **while a quorum of members is reachable**, before it logs one CRITICAL line and exits 1 for a supervised restart. Aeron leaves those states only once a quorum of followers reports its position, without a timeout. Size it above the time followers need to replicate the longest log a new leader may send them. It must exceed `ENGINE_REJOIN_PEER_WINDOW_MS`, or the boot is refused. |
| `ENGINE_REJOIN_PROBE_TERM_LENGTH` / `-Dengine.rejoin.probe.term.length` | `EngineLifecycle`, `PeerReachability` | Required by a member (`installMember`). deploy value `65536` (bytes, a power of two in 65536..1073741824). Term length of the rejoin watchdog's peer probe publications, which carry no data and open on a sparse term of their own instead of the consensus channel's. Each probe costs three terms on this member and as much again for the image on each peer, for as long as the member runs. A value outside the range or not a power of two refuses the boot. |
| `ENGINE_REJOIN_PROBE_STREAM_ID` / `-Dengine.rejoin.probe.stream.id` | `EngineLifecycle`, `PeerReachability` | Required by a member (`installMember`). deploy value `4306` (1..2147483647). Stream id of the participation subscription each member opens on its own consensus endpoint once its consensus module has left startup recovery, and of the peer probes aimed at it. Every member of a cluster must use the same value. A value outside the range refuses the boot; a value equal to the consensus stream id (`aeron.cluster.consensus.stream.id`) refuses to arm the watchdogs. |
| `ENGINE_CATCHUP_REFUSALS` / `-Dengine.catchup.refusals` | `EngineLifecycle`, `CatchupWatchdog` | Required by a member (`installMember`). deploy value `3` (1..1000). Failed catch-up attempts in a row after which a member reads the leader's log start; a member below it exits 78. Also how many readings in a row have to agree (at least 2). See [Log retention](#log-retention-and-a-member-that-was-away). |
| `ENGINE_CATCHUP_REFUSAL_WAIT_MS` / `-Dengine.catchup.refusal.wait.ms` | `EngineLifecycle`, `CatchupWatchdog` | Required by a member (`installMember`). deploy value `30000` (1000..3600000). The time bound next to the count: catch-up attempts failing for this long, or a leader's log not joined for this long, trigger the same read. It never ends a member by itself. |
| `RETENTION_FLOOR` / `-Dretention.floor` | `SnapshotLogPruner` | Required by a member (`installMember`). deploy value `apply`. `report` computes and logs the retention floor without applying it. |
| `RETENTION_MEMBER_WAIT_MS` / `-Dretention.member.wait.ms` | `SnapshotLogPruner`, `RetentionWatermark` | Required by a member (`installMember`). deploy value `1800000` (1000..604800000). How long the retention floor waits for a member that does not move before the purge proceeds without it. |
| `RETENTION_MEMBER_WAIT_BYTES` / `-Dretention.member.wait.bytes` | `SnapshotLogPruner`, `RetentionWatermark` | Required by a member (`installMember`). deploy value `2147483648` (1048576..1099511627776). How far behind the newest snapshot a member may be before the floor stops waiting for it. |
| `RETENTION_PROBE_TIMEOUT_MS` / `-Dretention.probe.timeout.ms` | `SnapshotLogPruner`, `CatchupWatchdog`, `LogExtent` | Required by a member (`installMember`). deploy value `5000` (100..60000). How long one read of the leader's log start from the leader's archive may take. |
| `RETENTION_RECHECK_MAX_MS` / `-Dretention.recheck.max.ms` | `SnapshotLogPruner` | Required by a member (`installMember`). deploy value `60000` (1000..3600000). After a purge pass the retention floor stopped, the floor is read again without a new snapshot: one poll interval later, then doubling up to this bound; a floor that rose starts a purge pass at once (a follower follows its leader's log start). |
| `RETENTION_OFFBOX` / `-Dretention.offbox` | `SnapshotLogPruner`, `OffBoxWatermark` | Required by a member (`installMember`). deploy value `off`. `required`: the purge never passes the member's off-box watermark, and a watermark that is missing, invalid, foreign or above the commit position holds the whole log, in every case for at most `RETENTION_OFFBOX_MAX_HOLD_BYTES`. `report`: the same evaluation, logged and exported, not applied. `off` with a watermark file present refuses the start. A member that ran with `required` and starts with `off` without a file prints one CRITICAL line at that start. |
| `RETENTION_OFFBOX_MAX_HOLD_BYTES` / `-Dretention.offbox.max.hold.bytes` | `OffBoxWatermark` (the log and the journals) | Required under `RETENTION_OFFBOX=required`, no default (65536..1099511627776, and at least one segment of the archive that records the log; anything else refuses the start). Under `off` and `report` it may be left out and is checked when given. The most log, in bytes behind the member's commit position, that is held for the off-box copy; past it the purge goes on and the gap is recorded. See [the limit of the hold](#the-limit-of-the-hold). |
| `RETENTION_OFFBOX_ALARM_BYTES` / `-Dretention.offbox.alarm.bytes` | `OffBoxWatermark` | Required by a member (`installMember`). deploy value `2147483648` (1048576..1099511627776). Log bytes held for the off-box copy above which every purge pass prints a CRITICAL line. An alarm, not a limit. |
| `RETENTION_OFFBOX_STALE_MS` / `-Dretention.offbox.stale.ms` | `OffBoxWatermark` | Required by a member (`installMember`). deploy value `3600000` (1000..604800000). Age of the watermark file above which every purge pass prints a CRITICAL line. It does not change the floor. |
| `JOURNAL_RETENTION_<JOURNAL>` / `-Djournal.retention.<journal>` | `JournalRetention`, `JournalRetentionAgent` | Required by a member with journals: the host reads it (`JournalRetention.Settings.fromEnv`), not `install`. deploy value `off`. One setting per journal of the engine (the core's are `JOURNAL_RETENTION_MONEY` and `JOURNAL_RETENTION_ORDER`, the matching engine's is `JOURNAL_RETENTION_SETTLEMENT`). `off`: nothing of the journal is ever purged. `report`: evaluated, logged and exported, nothing purged. `readers`: the member purges its journal recordings behind the registered readers. |
| `JOURNAL_RETENTION_REQUIRED_READERS_<JOURNAL>` / `-Djournal.retention.required.readers.<journal>` | `JournalRetention` | Required by a member with journals (`JournalRetention.Settings.fromEnv`). Reader names, separated by commas, that must have a valid file; one that has none holds the journal. `none` names no required reader and stands alone (`none` mixed with names is refused); an empty value is refused as ambiguous. No reader is ever named `none`: the reader tool and the reader files refuse it. |
| `JOURNAL_RETENTION_POLL_MS` / `-Djournal.retention.poll.ms` | `JournalRetentionAgent` | Required by a member with journals (`JournalRetention.Settings.fromEnv`). deploy value `60000` (1000..3600000). The interval between two passes. |
| `JOURNAL_RETENTION_PASS_TIMEOUT_MS` / `-Djournal.retention.pass.timeout.ms` | `JournalRetentionAgent` | Required by a member with journals (`JournalRetention.Settings.fromEnv`). deploy value `10000` (1000..600000). The budget of one pass over one journal (listing, one-record reads, purges). |
| `JOURNAL_RETENTION_ALARM_BYTES` / `-Djournal.retention.alarm.bytes` | `JournalRetention` | Required by a member with journals (`JournalRetention.Settings.fromEnv`). deploy value `2147483648` (1048576..1099511627776). Bytes of one journal a member holds above which every pass prints a CRITICAL line. An alarm, not a limit. |
| `JOURNAL_RETENTION_STALE_MS` / `-Djournal.retention.stale.ms` | `JournalRetention` | Required by a member with journals (`JournalRetention.Settings.fromEnv`). deploy value `3600000` (1000..604800000). Age of the oldest reader file above which every pass prints a CRITICAL line. It does not change the bound. |

| `ARCHIVE_FILE_SYNC_LEVEL` / `-Darchive.file.sync.level` | `ArchiveDurability`, `ArchiveBoot` | none, required: `0`, `1` or `2`. The archive's file and catalog sync level and the consensus module's file sync level; the settlement journal archive runs at `max(level, 1)`. An Aeron sync property that is set must equal it. See [Archive boot after a hard stop](#archive-boot-after-a-hard-stop). |
| `ARCHIVE_HOST_RESTART_VERIFY` / `-Darchive.host.restart.verify` | `ArchiveDurability`, `ArchiveBoot` | none, required: `recent` or `all`. What is verified after a host restart: the newest segments, or every segment of every active recording. |
| `ARCHIVE_HOST_RESTART_MIN_SEGMENTS` / `-Darchive.host.restart.min.segments` | `ArchiveDurability`, `ArchiveBoot` | none, required: `1..1024`. The newest segments `recent` verifies at least. |
| `ARCHIVE_EVIDENCE_MAX_BYTES` / `-Darchive.evidence.max.bytes` | `ArchiveDurability`, `ArchiveBoot` | none, required: `0..1099511627776`. The bound on the bytes kept under `oe-tail-evidence/`. |
| `CLUSTER_TIME_UNIT` / `-Dcluster.time.unit` | `time.ClusterTimeUnitSetting` | none, required: exactly `us` (lowercase, no whitespace). The unit of the consensus module's clock (`MicrosecondClusterClock`), cross-checked against the unit the log reports. `ms` is refused by this build. `-Daeron.cluster.clock` must not be set: this setting is the one source of the clock. A refusal exits 78. |

There are two entry points. `EngineLifecycle.install` (every process that is not
a cluster member: the replica, a projector, a tool) reads the shutdown bound,
the fatal exit grace and the external driver wait. `EngineLifecycle.installMember`
reads those and every row marked "a member": the watchdog bounds, the rejoin
probe, `CLUSTER_PORT_STRIDE` and the retention floor's settings. Either one
parses its settings before any thread starts and throws `EngineLifecycle.Refused`
(an `IllegalArgumentException`, message `[LIFECYCLE] REFUSED <reason>`) for one
that is unset, malformed or out of range; the host prints that line and exits
`Refused.exitCode()`, 78, which the units never restart. `watchQuorum` on a
lifecycle from `install` throws `IllegalStateException`: only a member arms the
watchdogs. The `JOURNAL_RETENTION_*` rows are not read by either: the engine
parses them at boot with the names of its journals
(`JournalRetention.Settings.fromEnv`), and an unset or bad value refuses the
start there.

One more setting is named by the kit and passed in by the host, because the kit
reads no environment for the replica: `TRANSPORT_DRIVER_CLIENT_LIVENESS_MS`
(1000..600000, deploy value `5000`) and `TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS`
(2000..1200000, above the liveness, deploy value `10000`) are the embedded replica
driver's client liveness and publication unblock timeouts, required with the
embedded driver (`ReplicaConfig.Builder.build` refuses them unset)
(`ReplicaConfig.Builder.driverClientLivenessMs`, `driverPublicationUnblockMs`;
`ReplicaConfig.driverClientTimeoutsRefusal` is the range check). They are the
same names the members read for their own embedded driver. With an external
driver the aeronmd's `aeron.client.liveness.timeout` and
`aeron.publication.unblock.timeout` apply instead.

### Log retention and a member that was away

Every member purges its own log after a snapshot (`SnapshotLogPruner`). A
member that is down while the others snapshot and purge comes back at its old
position and asks the leader for the log from there, so no member may purge
past what a member still needs. The rule is the same whoever leads:

- The **leader** holds its purge at the lowest position of any member. It asks
  its own consensus module every few seconds and remembers what it hears, so a
  member that goes silent is held at the position the leader last saw.
- A **follower** never purges past the leader's log start position, which it
  reads from the leader's archive (the archive endpoint of the cluster member
  string; the response comes back to a free port on the follower's own archive
  host). That position is in the archive catalog on disk, not in one node's
  memory.
- A **new leader** therefore starts with a log that reaches at least as far
  back as the old leader's. A member it has not heard from in its term counts
  at the new leader's own log start: nothing more is purged until that member
  reports or the bound passes.

The floor does not hold the log for ever. A member that has held it for
`RETENTION_MEMBER_WAIT_MS`, or that is `RETENTION_MEMBER_WAIT_BYTES` behind the
newest snapshot, is written off: the leader logs
`[RETENTION] CRITICAL: member N STRANDED` and purges past it. The wait runs
from the last time the member's position moved, or the last time it answered
while level with the leader: on a quiet log a member that is alive and has
everything is not waiting, and its wait starts when it stops answering. A
node that cannot work out its floor (its consensus module does not answer, a
follower cannot reach the leader's archive) holds its whole log for the same
wait, then logs a CRITICAL line and purges to its own snapshot again; while
the floor is unknown the pruner's `lastError()` says so. The time half of
the bound runs on the local clock and restarts when leadership moves; the byte
half needs no clock. A leader archive that REFUSES the follower's credential
(`authentication rejected`, or `UNAUTHORISED_ACTION` for its class) is a
configuration error, not an unknown floor: the follower holds its whole log
with no time or byte bound and logs a CRITICAL line naming the leader's
archive on every read. The refusal is sticky: a pass in between whose floor is
unknown (no leader during an election) still holds and names it; only a floor
that is known again (a successful read of the leader's log start) clears it.

### Log retention and a copy off the cluster's hosts

A deployment that keeps a copy of the cluster log off every host of the cluster
(a bundle store, a replica host) can make that copy bound the purge:
**retention holds what is not yet durably off-box, up to a set limit.** Past
`RETENTION_OFFBOX_MAX_HOLD_BYTES` the purge goes on without the copy and the gap
is recorded, see [the limit of the hold](#the-limit-of-the-hold). The fact "the log
is durably off-box below position X" is about storage outside the cluster, so it
is not carried in the replicated log. It lives in one small file per member,
`<clusterDir>/retention/offbox-watermark`, written by a command run on that
member's host:

```
java -cp <engine jar> com.openexchange.cluster.OffBoxWatermarkTool
  set     --cluster-dir <dir> --engine core|match --cluster-id <n> --genesis-id <g>
          --log-position-bytes <p> --source <name> [--allow-lower]
  release --cluster-dir <dir> --genesis-id <g> --up-to-log-position-bytes <p> --reason <text>
  show    --cluster-dir <dir>
  gaps    --cluster-dir <dir>
  clear   --cluster-dir <dir> --genesis-id <g>
```

Every value is a named flag with its unit in the name; a positional argument,
an unknown, missing or repeated flag exits 64. A refused input exits 65 and
leaves the file as it was: another engine, cluster id or genesis id than the
file's (`clear` first), a lower position without `--allow-lower`, a wrong
genesis id on `release` or `clear`. An I/O failure exits 1. The archiver runs
`set` on each member host after each verified upload and repeats the last
value from time to time; a member that missed an update holds more log and
nothing else.

The file is text, one `key=value` per line, LF line ends, in this order:
`format=offbox-watermark/1`, `engine`, `cluster_id`, `genesis_id`,
`log_position_bytes`, `released_up_to_bytes` (-1: none), `release_reason`,
`seq` (+1 on every write), `written_at_epoch_ms`, `source`, `sha256` (over
every byte above its line). It is replaced by temp file, fsync, atomic rename
and fsync of the directory. Anything else in the file makes it invalid.

With `RETENTION_OFFBOX=required` the pruner reads the file on every wake and
purges to the lowest of the node's own floor, the retention floor and the
off-box floor. Nothing is remembered between two reads. The floor below is the
hold without its limit (next section):

| File and identity | State | Off-box floor |
|---|---|---|
| no file | `ABSENT` | 0 (hold everything) |
| unknown key, missing key, wrong order, number out of range, CR, digest mismatch | `INVALID` | 0 |
| the member has no recorded genesis id yet | `UNBOUND` | 0 |
| `engine`, `cluster_id` or `genesis_id` differs from the member's | `FOREIGN` | 0 |
| `log_position_bytes` above the member's commit position, or the commit position cannot be read | `AHEAD` | 0 |
| valid | `VALID` | `max(log_position_bytes, released_up_to_bytes)` |

Under `off` the states are `OFF` (no file) and `IGNORED` (a file appeared
after the start, CRITICAL on every pass); neither bounds the purge.

#### The limit of the hold

**An unreachable store costs history off the hosts, never a disk and never an
engine.** The hold keeps at most `RETENTION_OFFBOX_MAX_HOLD_BYTES` (H) behind
the member's commit position (C). The bound the purge takes is the greater of
the floor above and `C - H`, in every state of the file: a store that is away,
and a file that is missing, invalid or foreign. While the commit position
cannot be read there is no limit; the log does not grow then.

- **What counts.** Bytes of the cluster log, from the off-box position to the
  commit position. A journal follows the same limit through the log position
  its records carry: under the limit a record at or below `C - H` is no longer
  held for the copy. The bytes of the journals themselves do not count. The
  disk needs H for the log, plus one segment and what is recorded until the
  next purge, plus the journal records written over the same stretch of log.
- **What does not change.** The purge takes the lowest of its bounds. The
  newest snapshot, the shadow floor, the retention floor (a member that was
  away) and the readers of a journal hold past the limit exactly as without it.
- **The alarms.** When the copy is a quarter of H behind, one WARNING line,
  repeated hourly. When the log on disk (C less where the archive says the log
  starts) is more than four segments past H, one CRITICAL line, repeated hourly
  and at once when the cause changes. It names what holds the log: a standing
  replay with its session id, a deletion the archive has not finished, the
  retention floor, the member's own floor or its newest snapshot. H has to be
  larger than the log between two snapshots, or this alarm comes with every one.
- **The gap.** Log the member no longer has and the copy does not have either.
  It is judged on every wake, by the position that was really copied (never by
  a release, which copies nothing) against the real start of the log. So log
  purged at the limit is a gap, and log purged under a release, log above a
  position lowered with `--allow-lower`, and log purged before
  `RETENTION_OFFBOX=required` was set. A purge that makes one is recorded before
  it is asked for, in `<clusterDir>/retention/offbox-gaps` (`OffBoxWatermarkTool gaps`):
  `gap=genesis_id=<g> from_bytes=<a> to_bytes=<b> opened_at_epoch_ms=<ms>
  extended_at_epoch_ms=<ms> closed_at_epoch_ms=<ms or -1>`, one line per gap,
  sealed and replaced like the watermark file. `from` is the off-box position,
  or the start of the member's log when the file does not say one. One CRITICAL
  line when the gap opens, then one an hour while it is open. A record that cannot
  be written does not stop the purge: it is said, kept in memory and written on
  a later wake. An invalid record is set aside as `offbox-gaps.invalid-<ms>`.
- **Afterwards.** The gap closes by itself when a `VALID` `log_position_bytes`
  is at or past its end, and the log is held at that position again. An outage
  after that is a new gap. Only a gap of the member's own genesis id grows or
  closes. A copy that resumes needs a snapshot taken after the gap.

A gap is one member's record: another member may still hold that log.

**The archiver closes its replay as soon as the store is away.** The purge can
meet a replay of the log it wants to remove (a copy that is catching up). The
archive refuses that purge; the pruner says so and tries again. A replay that
stands therefore holds the log past the limit until it is closed, and only the
alarm above tells.

The pruner thread outlives every refusal of the archive and every pass that
fails: it tries again, with twice the wait each time up to
`RETENTION_RECHECK_MAX_MS`. It ends only on a stop, on the loss of the media
driver, on the close of the engine's Aeron client and on a Java `Error` in a
purge pass, which may have been recorded and not done. After such an error the
member ends too: the thread hands it to the error handler of the engine's Aeron
client (exit 4 through `AgentExit`), and the restart works everything out again.
An `Error` in the wake hook (the shadow housekeeping) ends only that step:
`shadow_housekeeping_failures_total` counts it and the next wake runs.
`SnapshotLogPruner.healthProblem()` is the text for `/health` (null: all well):
a thread that was not started, has ended or has not woken for five minutes, and
every open problem.

An archive writes a line a second to every client session and ends a session
that has half a term of its response channel unread, after about 34 minutes on
the 256 KiB term of `StagingArchive.LOCAL_CONTROL_CHANNEL`. The recordings and
replays of the session go on, but every later call of the client fails. An owner
that keeps a client between two tasks calls `ArchiveSessions.read` in its own
loop and opens a new client when that returns false. The kit's own owners do;
`archive_sessions_reopened_total` counts the clients they replaced.

`RETENTION_OFFBOX_ALARM_BYTES` and `RETENTION_OFFBOX_STALE_MS` stay alarms. An
operator can end the hold earlier, per member: `release` raises the floor to the
released position, and while it is above the durable position every pass
prints `[RETENTION] CRITICAL: off-box hold released by operator up to <P>
(durable <X>): ...; reason: <text>`. The next `set` at or above the released
position clears the release.

What a member cannot see: a watermark at or below its commit position that
the store does not in fact hold. The member purges to it. The position must
come only from a verified upload; `source` and `seq` are in every pass line
for audit, and a store that lost data lowers the position with
`--allow-lower`.

Each pass prints `[RETENTION] off-box: floor <f> state <S> position <X> seq
<n> age <ms> source <s>`, and under `required` any state other than `VALID`
is the pruner's `lastError()`. `/ready` is not failed by a hold: a member that
keeps its log is healthy. `OffBoxWatermark.Gauge` lists the gauges the
engines export under their own prefix: `retention_offbox_mode` (0 off, 1
report, 2 required), `retention_offbox_state` (0 VALID, 1 ABSENT, 2 INVALID,
3 UNBOUND, 4 FOREIGN, 5 AHEAD, 6 IGNORED, 7 OFF),
`retention_offbox_position_bytes`, `retention_offbox_held_bytes`,
`retention_offbox_age_ms`, `retention_offbox_released_bytes`,
`retention_offbox_max_hold_bytes` (H, -1: none), `retention_offbox_behind_bytes`
(commit position less the copied position, -1 when not `VALID`),
`retention_offbox_gaps` (gaps recorded, kept over restarts),
`retention_offbox_gap_open`, `retention_offbox_gap_from_bytes`,
`retention_offbox_gap_to_bytes` (the last gap, -1: none), and in every mode
`retention_log_bytes` (commit position less the real start of the log, -1: not
known) and `retention_pruner_wake_age_ms` (since the pruner last woke, worked
out when it is read, so a dead thread cannot keep it low; -1: never started).

A follower never purges past the leader's log start, so a leader that holds
also holds its followers. Each member obeys its own setting: set the same
mode on every member, and turn `required` on only once every member runs a
build that knows it (write the watermark on every member first, then restart
with `RETENTION_OFFBOX=required`). To turn it off: `clear` on the member,
then restart with `off`.

There is no purge from outside the engine: `ArchiveHousekeeping` has no
command line entry point, and only the member's own `SnapshotLogPruner` calls
its purge, under every floor above. A member archive admits a purge only from
the engine's own session.

Every kit client of a peer's member archive presents a credential its host
passes in; none has a form without one. The catch-up watchdog takes it as
`EngineLifecycle.watchQuorum(context, archiveDir, peerArchiveCredentials)`, the
follower floor as `SnapshotLogPruner.reportWatermark(positions, isLeader,
peerArchiveCredentials)`, both through `LogExtent.remoteContext(...,
credentials, ...)`. In shadow mode `RemoteFloor` (the leader's listing of the
other members' attestations) and `ShadowPuller` (its listing clients and every
replication, through `ReplicationParams.encodedCredentials`) take the same
required credential in their constructors; the replica passes its `REPLICA`
credential to its puller. The replica's own archive admits only the same
kind of reader: a REPLICA key of the key table its host passes
(`ReplicaConfig.Builder.archiveKeys`, required), proven by the Archive
challenge, which may list and replay and nothing else; the replica's own
clients present an owner credential drawn in the process
([docs/replica.md](docs/replica.md#archive-access)). `BundleCapture.run(args, schema, policy)` reads the
engine's credential environment variable (`policy`, for example
`ME_AUTH_CREDENTIAL`; the environment is its only source), which must claim
class `REPLICA`, and exits 78 without it or when the engine's credential system
property is set at all; its staging archive
presents it to the source archive when it replicates
(`StagingArchive.launch(root, sourceCredentials)`).

A member that returns below the leader's log start cannot catch up: the leader
refuses every catch-up replay and the member times out and tries again. When the
leader's log holds several leadership terms, a member without state does not even
get there: Aeron replicates a log to it that starts at the leader's log start,
then tries to truncate it to 0 on every message of the leader, and the member
stays in CANVASS with an error for each. After `ENGINE_CATCHUP_REFUSALS` failed
attempts in a row (or `ENGINE_CATCHUP_REFUSAL_WAIT_MS` of failing), or when it
has not joined the leader's log for `ENGINE_CATCHUP_REFUSAL_WAIT_MS` whatever
its election did, the member's `CatchupWatchdog` reads how far its own state and
log reach and where the leader's log starts. A log that does not reach back to
its newest valid snapshot (or to 0 without one) does not count: the member then
stands at that snapshot, or 0. The member ends only when the leader's log starts
above it in `ENGINE_CATCHUP_REFUSALS` readings in a row (at least 2), one second
apart, from the same leader in the same term; another leader starts the count
again, and time alone never ends a member. It then logs one line and exits 78:

```
CRITICAL catch-up watchdog: member 0 needs repair: 4 catch-up attempt(s) in a row failed over 4012 ms: this member's log position 16256 is below the log start position 393216 of the leader (member 2). ... reason=NEEDS_REPAIR_BELOW_LEADER_LOG_START step=reseed this member; exiting 78
```

A restart cannot help, so a supervisor must not repeat it (the units set
`RestartPreventExitStatus=78`): the member stays down until it is reseeded, and
this line is its last error. A reseed replaces the member's cluster and archive
directories; set aside (rename, never delete) any journal folder that the engine
keeps outside these directories too, or the engine may refuse the journal of
another state. When the positions say the log is there, or the leader's
archive cannot be read, the member does not exit; it logs what it found and
checks again after the same number of further failures. A leader archive that
refuses the member's credential is named as such (`CRITICAL ... authentication
rejected`), never as a timeout.

A member checks the version (`MemberCompat`, generation and level) of every
leadership term message, log and snapshot before it applies anything from it,
and stops on one it cannot share a cluster with:

| Where the version came from | Exit | Why |
|---|---|---|
| Its own log or snapshot at start, `member-compat.seen` at start, its own wiring | 78 | A restart finds the same. The units leave it down until a compatible build is installed. |
| A message or the live log of another member while it runs | 1 | The next start may hear otherwise. The units restart it. |

```
Core node FATAL (exit 1): member version incompatible: this build is g8.0 (build abc1234), another member sent g9.0; a cluster runs level N and N-1 of one generation; nothing was applied, this member restarts and checks again; if this repeats, install a compatible build - node exiting, ...
```

A member of another version stops this way after every start for as long as the
cluster runs the other one; the unit's restart delay is the pace.

A cluster termination (`ClusterTool shutdown` or `abort`, or a termination
position another member sends) exits 1 too, so the units start the member again
on its own files. To keep a member down, stop its unit.

```
Core node stopping (exit 1): the cluster terminated this node, this process was not asked to stop - a supervisor restarts it; stop the unit to keep it down
```

Both the pruner and the watchdogs open their own Aeron clients on the member's
driver directory, so they behave the same with an embedded driver and an
external one. The pruner takes that directory from the live Aeron client of
the archive context it is given, not from the context's directory name.

### Journal retention

An engine's journals (the core's money journal and order journal, the matching
engine's settlement journal) are recordings in an archive of the member (the
agent is given that archive's client context). `journal.JournalRetention` is the only
class that purges one, and `journal.JournalRetentionAgent` runs it inside the
member on its own thread (`journal-retention`) with its own archive session.
A record is deleted from a member only when every registered reader has
durably applied it. Outside processes only deliver the readers' cursors.

A reader is registered by a file on the member,
`<clusterDir>/retention/journal-readers/<journal>/<reader>`, written by a
command run on that member's host (the engine jars carry it):

```
java -cp <engine jar> com.openexchange.cluster.journal.JournalReaderTool
  set     --cluster-dir <dir> --engine core|match --cluster-id <n> --genesis-id <g> --journal <j>
          --reader <r> --applied-journal-seq <s> --source <name> [--allow-lower]
  release --cluster-dir <dir> --genesis-id <g> --journal <j> --reader <r> --up-to-journal-seq <s> --reason <text>
  clear-release --cluster-dir <dir> --genesis-id <g> --journal <j> --reader <r> --reason <text>
  remove  --cluster-dir <dir> --genesis-id <g> --journal <j> --reader <r> --reason <text>
  show    --cluster-dir <dir>
```

Exit codes: 0 done, 64 usage (a positional value, an unknown, missing or
repeated flag), 65 refused input, 1 I/O failure. Registering a reader is its
first `set` (0 is legal) and is done before the reader first starts; a reader
with no file is not protected. `--applied-journal-seq` says "this reader has
durably applied every record of this genesis up to and including this
`journalSeq`". A lower value needs `--allow-lower` and prints a CRITICAL line.
Journal and reader names are 1 to 64 of `A-Z a-z 0-9 . _ -`.

The file is text, one `key=value` per line with LF line ends, in this order:
`format=journal-reader/1`, `engine`, `cluster_id`, `genesis_id`, `journal`,
`reader`, `applied_journal_seq`, `released_up_to_journal_seq`,
`release_reason`, `seq`, `written_at_epoch_ms`, `source`, `sha256` (over every
byte above its own line). It is replaced through a temp file, an fsync and an
atomic rename.

Every pass works from the files, the archive and the member's identity as they
are at that moment; nothing is remembered between passes. The states
(`JournalRetention.State`, the value of the state gauge):

| state | when | effect |
|---|---|---|
| `VALID` (0) | otherwise | purge up to `safeSeq`, the lowest `max(applied, released)` over the readers |
| `OFF` (1) | the journal's mode is `off` | nothing purged; reader files are ignored |
| `NO_JOURNAL` (2) | no recording of this genesis with bytes | nothing to do, no alarm |
| `UNBOUND` (3) | the member has no recorded genesis id yet | hold |
| `NO_READERS` (4) | no reader file | hold, said as below |
| `INVALID` (5) | a reader file is invalid | hold, CRITICAL |
| `FOREIGN` (6) | a reader file names another engine, cluster, genesis, journal or reader | hold, CRITICAL |
| `TAIL_UNKNOWN` (7) | the member's own journal tail cannot be read | hold |
| `AHEAD` (8) | a reader's bound is above the member's own journal tail | hold; it clears when the member catches up |
| `MISSING` (9) | a required or release-forbidden reader has no file | hold, said as below |
| `OFFBOX_HOLD` (10) | `RETENTION_OFFBOX=required`, the off-box watermark is not VALID and the hold is below its limit | hold |
| `RELEASE_FORBIDDEN` (11) | the file of a release-forbidden reader carries any release | hold, CRITICAL |

A reader file that is missing is said once per reader when it begins, again once
an hour, and once when the file is there. The line names the reader, what is
held and what to do:

| | `report` (purges nothing in any case) | `readers` |
|---|---|---|
| the reader has not registered since the member started, as on a new environment | information | WARNING: the disk use grows until it registers |
| a file this process has seen is gone | WARNING | CRITICAL: set it again now |

What a process has seen is not kept over a restart. The state, the gauges and
the text on `/health` do not depend on it.

A reader that stops moving holds the journal; nothing gives up for it. The
disk grows and two alarms are printed (`JOURNAL_RETENTION_ALARM_BYTES`,
`JOURNAL_RETENTION_STALE_MS`). The way past it is an operator's `release`
(said on every pass until a `set` reaches it) or `remove`, per member.

Release-forbidden readers. The engine declares, in code and per journal, the
readers whose unapplied records must never be purged on an operator's word
(`JournalRetention.Settings.releaseForbidden(journal, readers)`, `Set.of()` for
none; every journal must be declared before the agent is built, there is no
default and no environment setting). For such a reader the bound is
`applied` alone, and a file of it that carries any release (from the tool or
edited by hand with its digest recomputed) is `RELEASE_FORBIDDEN`: nothing of
the journal is purged until `JournalReaderTool clear-release` drops the
release (the reader's applied journalSeq is kept exactly, never raised), or the
reader's applied journalSeq reaches the release. A release-forbidden reader is
also required whatever `JOURNAL_RETENTION_REQUIRED_READERS_<JOURNAL>` says: a
missing file of it is `MISSING`. Each pass writes the declaration to
`<clusterDir>/retention/journal-release-forbidden/<journal>` (format
`journal-release-forbidden/2`, `journal`, `genesis_id` (the member's recorded
genesis at that pass, 0 while it has none), `poll_ms` (its pass interval),
`written_at_epoch_ms` (the time of that pass), `readers`, `sha256`); every pass
rewrites it. `JournalReaderTool release` and `remove` refuse such a reader with
exit 65; an invalid declaration refuses every release and removal in its
journal. Before the member's first pass there is no declaration: the tool says
it cannot tell and goes on, and the member's pass holds the journal.

The one `remove` of a release-forbidden reader that is done: its file is left
from another genesis (`FOREIGN`). There `--genesis-id` is the member's current
genesis, not the file's: the file must be valid, its `genesis_id` must differ
from `--genesis-id`, and `--genesis-id` must equal the declaration's
`genesis_id` (0 there means the member has not passed with a genesis yet).
The declaration must be fresh: written after the reader file's last write
(`written_at_epoch_ms` of both) and at most three `poll_ms` before the tool's
clock; otherwise it is refused as "declaration stale, retry after the next
pass". The tool prints the reader, the journal, the file's genesis and the
member's. A file of the current genesis, an invalid file and a missing file
are still refused with 65.

Runbook, a release-forbidden reader's file left from an earlier genesis (the
journal holds `FOREIGN` naming that reader): run `JournalReaderTool remove
--genesis-id <current genesis> --journal <j> --reader <r> --reason <text>`
(on 65 "declaration stale", wait one pass interval and run it again), then
`set` the reader for the current genesis to the journalSeq it has really
applied in that genesis, 0 if none. Never carry the old file's
`applied_journal_seq` over: it counts another genesis' records, and in this
genesis it would let records the reader never applied be purged. If `remove`
refuses because the file is invalid, check the file and delete it by hand,
then `set` the same way.

A purge removes whole segments. The first record at a segment base is read
through a bounded replay, and the base qualifies when that record is a whole
record of the journal's schema, its sequence is at most `safeSeq + 1`, its
epoch is the member's genesis (where the journal's records carry one), and,
under `RETENTION_OFFBOX=required`, its log position is at or below the
off-box floor (or the limit of the hold, when that is higher). An active
recording keeps two whole segments below its head. A
stopped recording whose last sequence is at or below `safeSeq` is deleted
whole, unless it is the recording that carries the member's journal tail; any
other stopped recording keeps its last segment. A recording whose records
carry another epoch is never touched. A recording whose sequence does not
rise with its positions is not purged and is reported as an ANOMALY. So is a
recording whose last record is this genesis' and whose first record carries
another genesis' epoch (one process run that wrote two epochs): it is neither
cut nor deleted. Epoch 0 at a recording's start reads as "written before the
member had a genesis" and is no other genesis'; an engine that never writes
before its genesis hands a strict profile (`JournalProfile.strictStartEpoch()`),
for which epoch 0 at the start is an ANOMALY too. A purge
the archive refuses (a reader's replay is below the target) is counted and
tried again on the next pass.

An engine hands the agent one `JournalProfile` per journal (stream, schema
id, the offsets of `journalSeq`, epoch and log position). The gauges
(`JournalRetentionAgent.renderMetrics(prefix)`, each labelled `journal`):
`<prefix>_journal_retention_mode`, `_state`, `_safe_seq`, `_tail_seq`,
`_retained_bytes`, `_recordings`, `_recordings_foreign`,
`_recordings_anomaly`, `_oldest_reader_age_ms`, `_purged_bytes_total`,
`_purge_failures_total`, `_last_pass_age_ms`, and per reader
`_reader_applied_seq{journal,reader}` and `_reader_released_seq{journal,reader}`.
`_retained_bytes` is exported under `off` too. `_recordings_anomaly` counts
the recordings that cannot be cut as far as their readers allow: a sequence
that does not rise, or an unreadable record at the start or at a segment base.
`lastError()` is the text for `/health` when a journal in mode `readers` is
held, when a pass fails or when the thread died; a hold never fails `/ready`.

The thread never throws into the member and never ends silently. Each
journal's pass is on its own: an exception or an error out of one is counted
(`_pass_failures_total{journal}`), said on a CRITICAL line, and the other
journal is still passed. `<prefix>_journal_retention_agent_state` is the
thread: 0 not running, 1 running, 2 the last pass failed, 3 dead until the
member restarts, 4 the engine could not start it
(`JournalRetentionAgent.renderNotStarted`). Alert rules have to fire on an
absent series as well as on a bad value.

The last record of each recording (the member's journal tail) is read by
`journal.RecordingTail`. Every replay it asks for starts where a frame starts:
the recording's start, a term base, or the end of the last message it read
from the same recording on an earlier pass. An archive raises a refused replay
start into the node's error handler, so a reader that probes for the last
frame fills the error log of a healthy member; this one asks for none. The
first look at a recording replays at most its last term, a later look only
what was recorded since, and nothing when the end has not moved. The record it
answers is the last whole message of the recording's last term, whatever it
remembers. A caller that reads a tail once (a restore) makes a `RecordingTail`
for the read; one that reads it again and again keeps it.

What a tail read costs: a first look replays from the base of the recording's
last term (or its start) to its end, so up to one journal term per recording,
read from disk and copied through an IPC replay publication the archive creates
with the recording's term length (three terms mapped sparse; pages are touched
as they are written, about the replayed bytes). The agent pays that on its
first pass after the member started, on the first pass after a failed pass
(the agent then opens a new archive session with new ports), after a stop and
a start of the agent, and for a recording whose end moved into a later term
since the pass before (more than the rest of a term was recorded between two
passes; at the default 60 s poll that is a journal writing more than a term a
minute). Every other pass replays the bytes recorded since, and nothing for a
recording that did not grow. Two series show it per journal:
`<prefix>_journal_retention_tail_read_bytes{journal}` (bytes the last
completed pass asked the archive to replay for tail reads) with
`_tail_read_bytes_total{journal}`, and
`<prefix>_journal_retention_last_pass_duration_ms{journal}`. The agent's ports
belong to its thread: no other thread reaches one, and a thread started after
a stop begins without any.

The negative-control seams (`JournalRetention.Seams`) are public statics for
the engines' tests; `JournalRetentionSeamsTest` holds them off by default and
unwritten by any main class.

### Duty-cycle and snapshot-duration series

`StallMetrics` exports the counters Aeron keeps per member for its slowest
work cycle and its slowest snapshot, so "does a snapshot stall this member,
and for how long" is read from `/metrics`. An engine opens one with its metric
prefix, its media driver's directory, its cluster id and service id
(`StallMetrics.open`), starts it and appends `render` to its metrics body. It
reads the driver's counters file through a read-only mapping of its own, so it
opens no Aeron client and is not hurt by one that closes; both driver modes.

| Source (Aeron counter type id) | Maximum `M` | Over-threshold count `C` |
|---|---|---|
| consensus module cycle (216, 217) | `<prefix>_consensus_module_max_cycle_time` | `<prefix>_consensus_module_cycle_time_exceeded` |
| clustered service cycle (218, 219) | `<prefix>_service_max_cycle_time` | `<prefix>_service_cycle_time_exceeded` |
| snapshot of every service, timed by the consensus module (234, 235) | `<prefix>_snapshot_total_max_duration` | `<prefix>_snapshot_total_duration_exceeded` |
| snapshot of this service, timed by its container (236, 237) | `<prefix>_snapshot_service_max_duration` | `<prefix>_snapshot_service_duration_exceeded` |
| driver conductor, sender, receiver cycle (system counters 26..31) | `<prefix>_driver_{conductor,sender,receiver}_max_cycle_time` | `<prefix>_driver_{conductor,sender,receiver}_cycle_time_exceeded` |
| archive agent cycle (103, 104), labels `archive_id` and `agent` (`conductor`; with dedicated archive threads also `recorder` and `replayer`) | `<prefix>_archive_max_cycle_time` | `<prefix>_archive_cycle_time_exceeded` |

Each maximum is three gauges: `M_seconds` (Aeron's counter: the maximum since
the component started), `M_last_rise_age_seconds` (seconds since it last rose,
-1 when it has not risen since the member began to sample it) and
`M_recent_seconds` (`M_seconds` when it rose within the last 300 s, else 0).
Each count is `C_total` (Aeron's counter), `C_last_age_seconds` and `C_recent`
(its rise between the newest sample and the one 300 samples before it: the
last 300 one-second intervals). Aeron keeps one maximum: a slow cycle below the
standing maximum does not move `M`, and shows in `C` when it was over the
component's threshold. A source with no Aeron counter on the member has no
series. `<prefix>_stall_sampler_age_seconds` is the time since the counters
were last read (-1 before the first read).

The counters are read once a second on the object's own daemon thread
(`stall-metrics-sampler`), never on a cluster service, consensus or driver
thread: one volatile read per source (14, and two per archive agent) and no
allocation.

### The start of a log line

`LogTimestamps.install()`, called first in a process's `main`, wraps
`System.out` and `System.err`. What a line starts with is decided for each of
the two streams on its own.

A stream that goes to the systemd journal (`JOURNAL_STREAM` names the device
and inode of the stream itself; the variable alone is not enough, a child
inherits it): the line starts with its priority, `<4>[CADENCE] ...`, which
systemd takes off and stores. The time is not written, the journal has it. The
priority comes from the level at the start of the line, after its own time and
its tags: `CRITICAL` and `FATAL` 2, `ERROR` 3, `WARN` and `WARNING` 4, `INFO`
6, `DEBUG` 7, none 6. `CRITICAL` and `FATAL` stay in the text, the other words
go. A continuation line gets the priority of the line above it.

Any other stream (a terminal, a file, a container's log): every line starts
with its time in ISO-8601 UTC with milliseconds:
`2026-11-27T11:44:31.654Z [SNAPSHOT] ...`. A line that
already starts with a time in that format (a logger that stamps its own lines
with `LogTimestamps.now()`), a continuation line (it starts with a tab, a
space, `Caused by: ` or `Suppressed: `) and an empty line are left as they
are. The head line of a printed stack trace is a line like any other and gets
its time. The text after the time is not changed. A line is collected and
handed to the stream below in one write (time, text, newline) when its newline
arrives, so two threads, or out and err over one file, never interleave inside
a line; a line without a newline is written on `flush()`; a line longer than
8192 bytes is written in pieces of that size, the time once before the first.

`EngineLifecycle.install(name, log, info)` takes a second sink for the lines
that are information (a watchdog was armed, and with which bounds), so an
engine whose `log` writes at its error level prints no error line on a healthy
start.

### Rejoin and peer reachability

The rejoin watchdog restarts a member whose election is stuck although its
peers are up. A restart cannot repair a quorum loss, and the survivor of one
may be the restore source of a recovering peer, so the watchdog trips only
with evidence that a quorum of members is reachable.

The evidence is outbound: the member holds one idle publication of its own to
every peer's consensus endpoint, on the participation stream
(`ENGINE_REJOIN_PROBE_STREAM_ID`), and a peer counts as reachable while its
driver answers that publication with status messages. The member counts
itself, so in a three member cluster one answering peer makes a quorum.

A peer answers only once its consensus module has left startup recovery: each
member opens one participation subscription on its own consensus endpoint when
its module state leaves INIT, and keeps it until the member stops. Nothing
reads it. Aeron's consensus module subscribes to the consensus stream as soon
as it is constructed, but it cannot vote until its clustered services have
loaded their snapshots, which can take minutes. A peer in that restore
therefore reads unreachable, and the survivor of a quorum loss stays up while
the peer restores, possibly from the survivor itself. A running peer reads
reachable, including one in the stuck election the watchdog exists for. A peer
on an older kit has no participation subscription and reads unreachable, so
with mixed versions the watchdog does not trip. The
wait (`ENGINE_REJOIN_WAIT_MS`) is counted over the time the quorum has been
reachable: peers that return after a long outage get a full wait to finish the
election. A gap in the evidence shorter than `ENGINE_REJOIN_PEER_WINDOW_MS`
does not restart the clock, and time after the last positive observation is
never counted. A peer that just died still reads reachable until the media
driver's publication connection timeout passes (Aeron's default is 5 s): keep
the window at or above that timeout. With an external driver the driver
outlives a halted member process, and keeps that process's subscriptions,
the participation subscription included, until its client liveness timeout
(`aeron.client.liveness.timeout`, Aeron's default is 10 s) passes; only then
do the status messages stop and the connection timeout start. There a peer
that just died reads reachable for up to the sum of the two (15 s with
Aeron's defaults), and the window has to be at or above that sum.
`ENGINE_REJOIN_WAIT_MS` must exceed the window, and a pair that does not
refuses the boot.
While no quorum is reachable the member stays up, not ready, and says so once
per election when the wait passes.

A follower that joins its leader's log has a third case. When the leader goes
away before the follower's service has joined, Aeron 1.54.3 waits without a
limit: the consensus module for the service, the service for the image of that
leader. The member never votes again, so a three member cluster that lost one
member has no leader, and where the old leader came back the cluster looks
healthy one member short. The watchdog reads the driver's counters: in
FOLLOWER_LOG_AWAIT or FOLLOWER_CATCHUP_AWAIT, once the image of the awaited
session is gone and nothing reads earlier log, the member exits 1 after
`ENGINE_REJOIN_PEER_WINDOW_MS` plus one poll with a quorum reachable. The driver
itself keeps the image of a dead leader for its image liveness and linger
timeouts first (10 s each by Aeron's defaults). A slow service behind a living
leader keeps its image and is waited for, however long. Counters that cannot be
read, or a driver without a sign of life, never count as a missing image.

A leader elect has the same gate with its own, longer wait
(`ENGINE_LEADER_ELECT_WAIT_MS`). Aeron 1.53 leaves LEADER_LOG_REPLICATION and
LEADER_READY only once a quorum of followers reports its append position, with
no timeout: a member whose voter vanished after the ballot, or whose followers
cannot hear it, stays leader elect for ever. The watchdog times each continuous
stretch in one of those two states within one election, over the time a quorum
is reachable, and restarts the member when it reaches the wait. Leaving the
state (LEADER_REPLAY, LEADER_INIT, CLOSED, a new election, canvass) restarts
the clock; a fall back to canvass is timed against `ENGINE_REJOIN_WAIT_MS`
from there. A leader elect stays in LEADER_LOG_REPLICATION while its followers
replicate the log it sends them, which is why this wait is longer than the
rejoin wait. A leader elect that has lost its quorum
stays up, as above. `ENGINE_LEADER_ELECT_WAIT_MS` must exceed the window.

Other settings are read by the engines and validated by the kit: the auth key
table and client credential (names per engine, see [docs/auth.md](docs/auth.md)),
the snapshot cadence thresholds (`SnapshotCadence`, defaults 1 GiB of log or
5 minutes), and the shadow settings `SHADOW_TERM_LENGTH`, `SHADOW_SCAN_PERIOD_MS`,
`SHADOW_DEEP_READ_PACE_MS`, `SHADOW_RETAIN_N`, `SHADOW_FLOOR_MARGIN`,
`SHADOW_ANCHOR_RULE` and the `SHADOW_PULL_*` puller settings (ranges in
[docs/shadow.md](docs/shadow.md)). The engine READMEs list the names they read.

### Archive boot after a hard stop

`ArchiveBoot.prepare` runs before every archive launch (both engines' member
archives, the settlement journal archive, the replica, the bundle staging
archive; `ArchiveLaunchSitesTest` scans for launches without it). After a hard
stop the archive then boots with a log that is exactly what it durably holds, or
the start is refused with a named reason (exit 78, one
`[ARCHIVE-TAIL] REFUSED reason=<NAME> ... step=<manual step>` line). In order:

1. One CRC-32C is computed: without the `java.util.zip` opens the start is refused
   (`CRC32C_UNAVAILABLE`) before anything is written.
2. The record checksum (CRC-32C, always on), no replay checksum, and the profile's
   sync level are set on the archive context.
3. An exclusive OS lock on `oe-archive.lock` is taken for the life of the process;
   Aeron's mark file is checked too (a moving activity timestamp is a live archive;
   a killed one is waited out, never refused).
4. `oe-archive-format` marks a directory whose every data frame carries a CRC. A
   directory with data and no valid marker, or a catalog entry without a checksum,
   is refused: such an archive cannot be told apart from a damaged one.
5. `oe-archive-host` records the kernel boot id. The same boot id means only a
   process died and the page cache survived; another one means the host restarted.
6. Every active recording's last segment is walked frame by frame, every data
   frame's CRC checked, and its tail classified: a torn last frame (a page-aligned
   zero suffix) is erased with Aeron's own erase and its bytes kept as evidence; a
   complete last frame Aeron's own recovery would refuse (a padding frame across a
   page, a frame across its 1 MiB read chunk) gets its stop position written; any
   other shape is refused by name. Every step is recorded in `oe-tail-repairs.log`
   and repeated safely after a crash in between.
7. After a host restart at an effective sync level 0 (the lowest level any run
   used since the host last booted), the newest segments (or all) are verified and
   the log is cut at the first lost write: the member rejoins and catches up, and
   stays flagged (`oe-host-restart-loss.pending`,
   `<prefix>_archive_host_restart_loss_unacked 1`) until an operator runs
   `java -cp <kit> com.openexchange.cluster.ArchiveLossAck <archiveDir> --operator <name> --note <text>`.
   The flag is raised on every such host restart, also when nothing was found to
   cut: a lost suffix reads as a clean end. A cut or an end below the newest
   snapshot, below the last term base or below every peer's log start, a cut on a
   journal whose continuity the engine has not shown, damage that is not a lost
   write, or a catalog stop older than the data on disk is refused instead. At
   level 1 or 2 only the one unforced block may be cut, without a flag.
8. A member's log whose data on disk ends below what is known to have been recorded
   is refused, on a process restart and after a host restart at every level: below
   the last term base or the newest snapshot of the recording log, or below the
   stop position of a cleanly stopped log. The reason is `LOG_DATA_MISSING`; after a
   host restart at level 0 an active log keeps the reasons of item 7.
9. Any other active recording without a segment file is flagged and the archive
   starts: Aeron creates the first segment file before the first frame, so the
   recording either stopped in that moment or lost its files, and the archive
   cannot tell which. On a process restart and at levels 1 and 2 the entry carries
   `no_segment_file=1`, with `recorded_position` where the recording log holds a
   higher one; after a host restart at level 0 it is the entry of item 7, with its
   `end_position`. Not flagged, only logged: a snapshot recording without a frame
   that no recording log entry names (an unfinished snapshot), and files that this
   boot's own interrupted cut deleted: that cut is finished under its own entry.

Never run `ArchiveTool verify` on a member's archive: after a cut at a segment
base it reports the stop as an invariant violation and marks the recording
INVALID (Aeron launches it), and its "y" answer removes a complete last frame
that may be committed. Every refusal names its own manual step instead.

The engine keeps the returned `TailReport` for the life of the process (it holds
the lock), calls `verifyAfterLaunch` once the archive runs, adds
`TailReport.metrics(prefix)` and `ArchiveLossAck.metricsLines` to `/metrics`,
and passes its archive directory to `EngineLifecycle.watchQuorum(context,
archiveDir, peerArchiveCredentials)` so the catch-up watchdog names the
loss when a member with a pending loss flag can no longer catch up (exit 78,
`HOST_RESTART_CUT_BELOW_LEADER_LOG_START` when it cut its log, else
`FLAGGED_LOSS_BELOW_LEADER_LOG_START`).

## License

Apache License 2.0.
