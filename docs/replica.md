# Replica process (`com.openexchange.cluster.replica`)

A replica is a fourth process next to a three-member cluster. It is not a
member: it never votes, holds no client sessions and sends the members nothing
but backup queries. It follows the cluster through Aeron `ClusterBackup`,
applies the committed log into its own engine instance and writes
[shadow images](shadow.md) from that state. The members pay nothing for those
images.

Its backup queries prove its REPLICA key through the backup challenge
(`OE-BKUP2`, see [auth.md](auth.md#backup-queries)): the host passes
`ClusterCredentials.backupSupplier()` as `ReplicaConfig.Builder.credentials`
and the key's `archiveSupplier()` as `archiveCredentials`.

The engine supplies the state machine (`ReplicaEngine`), parses its own
settings into a `ReplicaConfig` and starts `ReplicaProcess`. The kit never reads
an environment variable; the engine README lists the setting names (in core:
`java -jar core-cluster.jar replica`, settings `REPLICA_*`).

## Threads

| Thread | Job |
|---|---|
| `ClusterBackup` agent | Queries a member every query interval, retrieves the member's newest snapshot set, records the live log L into the replica's own archive. |
| `shadow-reader-R<slot>` | Bootstrap once, then follow L, apply it to the engine, raise shadow triggers. |
| shadow writer | Serializes, self-checks and records shadow images. Reads the fence latch before every write. |
| `shadow-housekeeping-R<slot>` | Shadow retention (the only shadow purger), purge of L below the floor, trim of retrieved member sets, purge of orphan recordings. |
| node endpoint | `/health`, `/ready`, `/metrics`, `/activity`. |

Media driver: embedded (dev, demo, tests) or an external `aeronmd`
(production). In embedded mode, when `AERON_DIR` already exists, a driver
heartbeat at most `REPLICA_DRIVER_DIR_ACTIVE_MS` old (10 000, 2000..600 000)
means a live driver owns the directory: the replica refuses to start
(ActiveDriverException) and never takes over an `aeronmd`. A crashed driver's
directory counts as stale only after this long, so an embedded replica
restarted sooner after a kill -9 does not start until then. The check is
the kit's `EmbeddedDriverDir`, shared with core members' embedded drivers
(`CORE_DRIVER_DIR_ACTIVE_MS`); the replica keeps Aeron's
`ActiveDriverException` text, a member's refusal reads `AERON_DIR <dir> has a
live media driver (<others>; heartbeat <age> ms old, bound <bound> ms): stop it
or point this member at its own directory`. Close order: endpoint, follower (reader, then writer, so an
in-flight write aborts), housekeeping, clients, backup, archive, driver, then
(a decided re-bootstrap only) `cluster/` moved aside. Exit code 1 on any fault,
3 on a decided re-bootstrap (the unit restarts it: `RestartForceExitStatus=3`),
143 on a signal, never 0 on a fault.

## Archive access

The replica archive's control endpoint (slot port offset 1) is a UDP endpoint
the members reach over the network: they list it and pull shadows from it
(`ShadowPuller`, the leader's `RemoteFloor`). It is never open:

- Every remote control session must answer the Archive challenge (`OE-ARCH2`,
  see [auth.md](auth.md#archive-sessions)) for a REPLICA key of the key table
  the host passes as `ReplicaConfig.Builder.archiveKeys` (core: the members'
  `CORE_AUTH_KEYS`). A member presents its own REPLICA credential
  (`CORE_AUTH_CREDENTIAL`). No credential, the v1 static credential, a wrong
  proof or a key of another class is rejected at connect.
- An admitted reader may only list recordings, read a recording's descriptor
  and position, and replay: what a listing and the source side of a
  replication need. Purge, truncate, delete, start, stop or extend a
  recording, replicate into this archive, detach, attach or migrate segments
  and stopping replays are refused with `UNAUTHORISED_ACTION`.
- The replica's own clients (follower, shadow writer, housekeeping, the
  backup's local archive client, the replica's own puller), all built by
  `ReplicaContexts.localArchiveClient(config)`, present an owner credential
  drawn when the config is built and may do anything. A client built from
  another config, or another process on the replica's media driver without
  it, is rejected. Keep the replica's driver directory to the replica.

The key table is required: without it, with an empty one, or with one that
holds no REPLICA key, `ReplicaConfig.Builder.build` refuses the start and
names the setting (`CORE_AUTH_KEYS is required: ...`, `CORE_AUTH_KEYS has no
REPLICA key: ...`). There is no setting that opens the archive.

## Bootstrap

The reader waits for L, scans the local shadows once, and takes the first path
that matches:

| Local state | Action |
|---|---|
| Shadows of two or more geneses | Refuse, exit 1. |
| A usable shadow at or above the start of L | Restore from it. The replica starts UNVERIFIED (below). |
| No shadow, L starts at 0 | Replay from genesis. Verified from the start. |
| No shadow (or every one below the start of L), L starts above 0, `SHADOW_PULL_SOURCES` set | Pull the newest ALIGNED with `P_s >= L.start` from the sources, verify it locally, restore from it (`restore_path` PULLED_SHADOW, code 3). Candidates of two or more geneses across the sources refuse, exit 1. |
| No shadow, L starts above 0, nothing pulled | Refuse with a runbook: copy a VERIFIED shadow of this genesis from a member into `BASE_DIR/archive`, or wipe `BASE_DIR` while a member still holds the log from 0. The text ends with ` pull: disabled` or ` pull: tried <n> sources, <c> candidates, refused <r>, last: <reason>`. |
| Shadows exist, all refused or below the start of L | Refuse as above, with usable and refused counts. |

One restore or genesis per process. A failure after the restore halts.

## Re-bootstrap

When the members pruned their logs past this replica's L, the supplier refuses
every live log replay below its start (`Live log replay failed ...
errorCode=INVALID_POSITION`, counted
`shadow_replica_backup_replay_below_start_total`). After
`SHADOW_REBOOTSTRAP_REPLAY_FAILURES` (3, 0..1000; 0 counts and never acts) such
refusals in a row, with L's live recording not alive, and the loop guard
passed, the follower looks for a VERIFIED shadow of this genesis above
`L.stop`, of a kind `SHADOW_PULL_KINDS` accepts. It checks its own archive
first; only when none is held does it pull an ALIGNED with `P_s > L.stop` from
the sources and verify it. A shadow at or below `L.stop` never qualifies. A
MAX_REPLAYS refusal or live log progress resets the run.

The follower logs `CRITICAL replica re-bootstrap: members pruned past
L.stop=<s> (<n> replay refusals); pulled ALIGNED at <P> from <source>; backup
state will move to <dir>; restarting` (or `local VERIFIED ALIGNED at <P>
already held`), counts `shadow_replica_rebootstrap_total`, and reads 503
`rebootstrap: restarting`. The process close moves `BASE_DIR/cluster` to
`BASE_DIR/cluster.rebootstrap-<utc>` after the backup and the archive closed,
keeps the newest `SHADOW_REBOOTSTRAP_KEEP` (2, 1..100) moved dirs, and exits 3.
The restart records a new L from the supplier's start and restores from the
shadow. The old recordings are orphans that housekeeping purges.

A process that stopped between the decision and the move (kill -9, or a media
driver loss, which exits 3 without the close) keeps the shadow and `cluster/`.
The next start restores from that shadow, sees the same refusals and decides
again from the local shadow, without a pull. The rule reads only the archive
and `rebootstrap.count`; the backup's mark files are recovered by Aeron's
liveness timeout. A replica without `SHADOW_PULL_SOURCES` re-bootstraps when
the operator copied such a shadow into `BASE_DIR/archive`.

Loop guard: `BASE_DIR/rebootstrap.count` holds one epoch ms per decision. More
than `SHADOW_REBOOTSTRAP_MAX_CONSECUTIVE` (3, 1..100) inside
`SHADOW_REBOOTSTRAP_WINDOW_MS` (3 600 000, 60 000..604 800 000) refuses, exit 1.
Nothing deletes `cluster/` or edits the backup RecordingLog. The replica slot is
stable for the life of `BASE_DIR`: one slot per replica.

Refusals start with `FATAL replica: re-bootstrap refused: ` followed by the
reason and a runbook: `re-bootstrap loop: <n> in <w> ms; members prune faster
than this replica catches up`, or `re-bootstrap needs SHADOW_PULL_SOURCES (...
L.stop=<s>, no local VERIFIED shadow above it)`. The text `no local shadow and
the cluster log starts at` belongs to bootstrap only.

When no qualifying shadow is held and no source lists one above `L.stop`, the
replica does not exit. `/ready` reads 503 `re-bootstrap not taken: no source
lists a shadow of kind ALIGNED above L.stop=<s>`, or `<c> candidates of kind
ALIGNED above L.stop=<s>, none pulled and VERIFIED`. The line is logged at most
once per `SHADOW_REBOOTSTRAP_NOT_TAKEN_LOG_MS` (60 000, 1000..86 400 000), and
`shadow_replica_rebootstrap_not_taken_total` counts every attempt. While this
lasts, every attempt lists each source once per `SHADOW_PULL_PERIOD_MS` for
`SHADOW_PULL_STARTUP_WAIT_MS`, and the next attempt follows as soon as the next
`SHADOW_REBOOTSTRAP_REPLAY_FAILURES` refusals arrived. A single replica stays
here until a second producer writes an ALIGNED above its `L.stop`; until then,
copy a VERIFIED shadow into `BASE_DIR/archive` or wipe `BASE_DIR`. (That is for
the replica. When a member is reseeded, set aside, never delete, any journal
folder that the engine keeps outside its cluster and archive directories.)

A stop (SIGTERM or close) during a bootstrap or re-bootstrap pull ends the pull
before its next pass instead of waiting for `SHADOW_PULL_STARTUP_WAIT_MS`: an
in-flight copy is stopped and its partial recording purged by the puller's own
thread, the stop is neither a refusal nor a "re-bootstrap not taken", and the
process exits 143 within the usual close time.

If the media driver is lost after a re-bootstrap was decided, the process still
exits 3, because the restart was already decided. The components are not
closed, so `cluster/` is not moved and the next start decides again.

A genesis start compares every member snapshot named after its ADOPT against
the adopted genesis. The housekeeping purge gate holds from the ADOPT until the
first compare passes (`genesis check armed at ADOPT: genesisId <g>`).

The pulled shadow a re-bootstrap restores from may be any producer's ALIGNED:
with members in shadow mode the designated follower's `F<id>` copy is pulled
from that member's (or a peer's) archive and restored at the second start
(LOCAL_SHADOW). Crashed writes of the replica's own producer from before this
process are purged by the kit's `CrashedWriteSweep` through retention.

### A replica with dropped entries

A replica that followed a leader whose entries were dropped finds it by the same
rule as a member ([readiness](readiness.md#dropped-entries)): it purges its own
images above the base of the later term, moves the backup state aside and starts
again (exit 3, the loop guard counts it). `dropped-entries.mark` in `BASE_DIR`
refuses an image the purge did not reach.

The backup learns the later term only from a replay that runs. While the members
have committed less than the replica holds, no replay runs and `/ready` is 503 with
`log-ahead`; nothing is done, a healthy replica can be ahead of a new leader for a
moment. Once their log has passed the replica's end and no entry begins there,
the log is another one: after `rebootstrapReplayFailures` such refusals in a row
the replica starts again the same way. The new copy of the log brings the term, and
images above its base are refused then.

## Trust after a restore

A replica that did not replay from genesis cannot know that its restored state
belongs to the history it now follows. Until it proves it, it is UNVERIFIED:

- `/ready` is 503 with a detail starting `unverified continuation`.
- No STANDBY or LOCAL shadow is written.

Two checks decide:

1. **Cluster identity.** The member snapshot named by the newest backup
   response must carry the genesis of the local shadows. Only a complete copy
   counts (BEGIN and END markers present); a copy refused by its envelope is
   not read again. The check repeats for every newly named snapshot. A mismatch
   fences with `FATAL replica: cluster genesis <g2> != local shadows <g1>; wipe BASE_DIR`.
2. **Byte alignment.** At every ALIGNED trigger the serialized image is held
   and compared with the member snapshot the backup retrieved at the same log
   position. Equal: the replica becomes (or stays) VERIFIED and the held shadow
   is written. Different: see "Live oracle" below. The compare runs at every ALIGNED, so a
   verified replica that later diverges is caught at its next ALIGNED.

**Stall bound.** `REPLICA_VERIFY_WAIT_MS` (default 180 000) bounds a stall, not
the elapsed time. The clock runs only while the replica makes no progress
toward verification; it resets when the applied position advances toward the
target snapshot, when a retrieval passes its previous byte maximum, or when a
compare completes. On expiry: `FATAL replica: unverified continuation at <applied> (history mismatch or a stalled backup); wipe BASE_DIR`.
Boot refuses a value below 2 x query interval + cooldown.

**What to expect.** After a normal restart the replica stays 503 until the next
member snapshot is retrieved and compared: about one member snapshot cadence
(measured 300 to 313 s with the default 5 minute cadence). This is by design;
an unverified replica never writes a shadow a member could restore from.

## Shadow triggers

| Trigger | Kind | When busy |
|---|---|---|
| Cluster snapshot action (`SNAPSHOT`, 0) | ALIGNED | The reader blocks until the writer is idle or `REPLICA_ALIGNED_WAIT_MS`; the deadline fences. |
| Standby toggle (`SNAPSHOT`, 1) | STANDBY | Skipped, counted. |
| No action frame for the fallback interval of cluster time | LOCAL | Skipped. An idle log never fires. |

A trigger only records what is due; the image is serialized after the poll that
raised it returned normally, so nothing is written after a failed apply.

## Fences

Any throwable out of an apply, a self-check failure, a writer failure, a change
of L or an identity mismatch latches the fence and aborts the in-flight write.
After a fence nothing is written, from any thread. Every fence line names the
position and the reason. A fence has one of three families:

| Family | Cause | Then |
|---|---|---|
| Mismatch | the member copy at P opened, holds this replica's genesis, and its bytes differ | hold (see "Live oracle"); exit only on stop (143), driver loss (1) or `REPLICA_MISMATCH_HOLD_MS` (1) |
| History | a member copy of another genesis (at the compare or at the genesis check), or a member snapshot at a position this replica applied past without a SNAPSHOT action there | own shadows above the last EQUAL position or the restore point, whichever is higher, are purged and the ones at or below it kept (`poisoned shadows purged: [...] (above <P>, the last EQUAL position or the restore point; kept at or below <P>; <n> refused)`), awaited for at most `REPLICA_FENCE_PURGE_WAIT_MS`, then exit 1; runbook: wipe `BASE_DIR` |
| Fault | everything else | exit 1 |

An `Error` (out of memory, for example) in the replica's archive, embedded media
driver or backup is no fence: the process halts at once with exit 4
(`AgentExit`), closing nothing. Aeron would end only that part's thread and leave
the rest running. A thread of these parts that ends for no reported reason is a
fault, exit 1.

## Live oracle

At every ALIGNED the held image is compared with the member service snapshot
the backup retrieved at the same position, in this order:

1. The copy's envelope must open (length and CRC32C). A copy that does not open
   is UNREADABLE: torn or incomplete, never a divergence. It is counted
   (`shadow_oracle_unreadable_total`), logged once per recording, and the held
   image keeps waiting. An UNVERIFIED replica whose stall bound runs out on such a
   copy names it: `...; wipe BASE_DIR; the last member copy at <P> (rec <id>) was unreadable: <reason>`.
2. A stub (members in `SNAPSHOT_MODE=shadow`) is compared by identity; a full
   copy byte for byte.
3. When the bytes differ, the copy's genesis decides: genesis 0 (taken before
   the ADOPT) is ignored; another genesis is a history fence; the same genesis is
   a byte mismatch.

A byte mismatch is never adjudicated by the replica. It latches
(`shadow_oracle_mismatch_total`, `shadow_oracle_mismatch_position`), stops
applying and writing, reads 503 with the readiness field `recovery=fenced:oracle mismatch at <P>: <detail>`, and
keeps `/metrics`, the housekeeping thread and the evidence:

- `BASE_DIR/mismatch/<P>/`: `replica.image`, `member.image`, `report.txt`
  (positions, term, both geneses, lengths, first differing byte, both SHA-256
  digests, the member copy's recording id). Plain files, never recordings. A dump
  I/O failure sets `shadow_oracle_dump_incomplete 1` and never changes the hold.
- The retrieved set at P is pinned (never trimmed; `shadow_retrieved_sets` may
  read K+1) and the log purge of L is frozen, so an offline replay from the
  previous VERIFIED shadow to P stays possible.

The hold survives a restart. The replica reads `BASE_DIR/mismatch` when it
starts: every directory `<P>/` is a mismatch on record until it holds both a
complete `report.txt` and `resolved.txt`. With one on record the replica is held
from the start, before its first housekeeping pass:

- `/ready` is 503 from the first probe on, with
  `held: oracle mismatch at <P> on record in <dir>`;
  `shadow_oracle_mismatch_latched` is 1 and `shadow_oracle_mismatch_position` is P.
- The retrieved set at P stays pinned, other sets are trimmed to
  `REPLICA_RETRIEVED_SETS_KEEP`. The log purge and the orphan purge stay frozen.
- It restores from a shadow below P (or replays from genesis when it has none
  and L starts at 0), applies up to P and compares there with the disputed copy:
  the recording and the SHA-256 that `report.txt` names. Another copy at P,
  retrieved later, is not compared. Until then no shadow is written, no other
  ALIGNED is compared, no re-bootstrap is taken and `REPLICA_VERIFY_WAIT_MS`
  does not run.
- The same difference latches the hold again (the report gains a
  `re-latched at` line). A compare that cannot run holds too, and the reason says
  why: the report is missing, torn or unreadable, the disputed copy is gone, holds
  other bytes or does not open, no shadow below P restores, the log has no
  snapshot action at P. It never goes on to the next ALIGNED.
- A mismatch directory that cannot be listed, or a directory in it whose name is
  no position (`lost+found` aside), holds the replica without a position: nothing
  is applied, written or trimmed. Plain files next to the `<P>/` directories are
  ignored.

One thing settles a mismatch: the compare with the disputed copy ran again and
matched. The replica then writes `<P>/resolved.txt` and keeps the dump. A settled
mismatch has no effect on later starts; a new one at the same P replaces the dump
and opens the record again.

A wipe of `BASE_DIR` takes the records with it. When only the archive is wiped or
lost and the record is left, the replica stays held. That hold, and every other
one whose compare cannot run, ends only when an operator stops the replica, moves
`<P>/` out of `BASE_DIR/mismatch` and starts it again.

When the record itself cannot be written (a full or read-only disk), the replica
holds, writes it again on every housekeeping pass, and does not exit:
`REPLICA_MISMATCH_HOLD_MS` counts for nothing until the record is on disk. Until
then `/ready` says what is missing (`the hold is not on record` or `the report of
the hold is not written`) and `do not restart this replica`.

`REPLICA_MISMATCH_HOLD_MS` and `shadow_oracle_hold_ms` count from the moment the
hold latches in this process.

Runbook: read `/metrics`, copy the dump, adjudicate offline (replay the captured
log with `LogSpliceRunner`), then stop and wipe or keep.

Freshness: STANDBY and LOCAL are written only while the newest member snapshot
the backup named or retrieved is at or below the last EQUAL position; otherwise
they are skipped (`shadow_oracle_stale_named_total`) until the next EQUAL at or
above it. ALIGNED needs nothing but its own compare.

### Rollout gate for `SNAPSHOT_MODE=shadow` on members

Switch a member only when, over the agreed window, read twice from the same
replica `/metrics` and subtracted:

- `shadow_oracle_mismatch_total` delta == 0
- `shadow_oracle_other_genesis_total` delta == 0
- `shadow_oracle_match_total` delta == `shadow_trigger_total{kind="ALIGNED"}` delta
- `shadow_oracle_unreadable_total` and `shadow_align_unverifiable_total` deltas explained
- `shadow_replica_verified == 1`

| Setting | Default | Range |
|---|---|---|
| `REPLICA_MISMATCH_HOLD_MS` | 0 (hold until stopped) | 0..604800000 |
| `REPLICA_MISMATCH_DUMP_MAX_MB` | 2048 (per image file; 0 writes the report only) | 0..16384 |
| `REPLICA_FENCE_PURGE_WAIT_MS` | 30000 | 1000..600000 |
| `REPLICA_MEMBER_CADENCE_MS` | 0 (not checked) | 0..86400000; when set, `REPLICA_READY_SHADOW_AGE_MS` must cover it plus `REPLICA_VERIFY_WAIT_MS` |

## Readiness

`/ready` is 200 only when all of these hold; the detail names the first that
fails:

1. Bootstrap done, not refused, not fenced, VERIFIED.
2. The reader ticked within `REPLICA_READY_STALE_MS`.
3. No disk-full shadow write outstanding.
4. A live recording L exists and its position counter is alive.
5. Recorded minus applied is at most `REPLICA_READY_MAX_LAG_BYTES`.
6. The newest shadow is younger than `REPLICA_READY_SHADOW_AGE_MS` (0 disables).
7. Wall clock minus the cluster time of the last applied frame is at most
   `REPLICA_READY_TIME_LAG_MS` (0 disables). The engine leader keeps a liveness
   timer, so a healthy log ticks at least once a second; a still log means a
   frozen or partitioned supplier.

The backup agent's own state is never an input. `/health` covers only the
reader and housekeeping threads (`REPLICA_LIVENESS_STALE_MS`).

## Activity

The replica reports every step it takes. It is off the latency path and sends
the members nothing for this: the events are kept in the process.

`ReplicaActivity` is a ring of the last `REPLICA_ACTIVITY_CAPACITY` events
(1024, 16..65 536). Every thread appends to it under one short lock. Each event
is also one INFO line, `[REPLICA] activity #<seq> <KIND>[ <shadow kind>][
pos=<p>][ bytes=<n>][ us=<d>]: <message>`, and one count in
`replica_activity_events_total{kind}`.

An event has a sequence number (1, 2, ... for the life of the process), the
wall time in microseconds, its kind and severity (INFO, WARN, CRITICAL), the
shadow kind when it is about one shadow, the log position it is about, a
duration in microseconds and a size in bytes where they apply, and a message.

| Area | Kinds |
|---|---|
| Process | `PROCESS_STARTED`, `STOPPING`, `DRIVER_LOST` (external driver), `AERON_ERROR` |
| Bootstrap | `LOG_RECORDING_FOUND`, `SHADOW_PULLED` (start and result, with size and duration), `RESTORED` (kind, size, load and restore time), `GENESIS_START`, `REFUSED` |
| Follow | `FOLLOW_STARTED`, `CAUGHT_UP`, `FELL_BEHIND` (above `REPLICA_READY_MAX_LAG_BYTES`), `APPLIED` (at most one per `REPLICA_ACTIVITY_APPLIED_SAMPLE_MS`, 10 000, 1000..3 600 000, while the log moves), `LIVE_RECORDING_LOST`, `LIVE_RECORDING_ALIVE`, `GENESIS_ADOPTED` |
| Backup | `MEMBER_SNAPSHOT_NAMED`, `MEMBER_SNAPSHOT_RETRIEVED`, `BACKUP_RESET` |
| Shadows | `SHADOW_TRIGGER`, `SHADOW_SERIALIZED` (size, serialize time), `SHADOW_SKIPPED` (and why), `SHADOW_WRITE_STARTED`, `SHADOW_WRITE_DONE` (recorded size, hand-off to recorded time), `SHADOW_WRITE_FAILED` |
| Oracle | `ORACLE_MATCH`, `ORACLE_MISMATCH`, `ORACLE_OTHER_GENESIS`, `ORACLE_UNVERIFIABLE`, `ORACLE_TIMEOUT`, `ORACLE_SUPERSEDED`, `VERIFIED`, `VERIFICATION_LOST` |
| Housekeeping | `SHADOWS_PURGED` (retention, or a history fence), `FLOOR_MOVED`, `LOG_PURGED` (bytes purged), `RETRIEVED_SETS_TRIMMED`, `ORPHANS_PURGED`, `CRASHED_WRITES_PURGED` |
| Faults | `REBOOTSTRAP_DECIDED`, `REBOOTSTRAP_NOT_TAKEN` (as often as its log line), `FENCED`, `HELD` |

A member restoring from the replica's archive (a pull) is served by the Aeron
Archive inside the process. The archive has no hook that names the remote
caller, so the replica cannot report it; the member's own pull is the record.
A refused session or request is an Aeron archive warning on the replica's
error handler (`authentication rejected`, `unauthorised archive action`).

`GET /activity?after=<seq>&limit=<n>` answers JSON. `after` is a sequence
number (0 or more, default 0), `limit` 1 to the capacity (default 100). Any other
parameter, a repeated one or a value that is not a plain decimal number is 400
with `{"error": ...}`.

```
{"schema":1, "instance":<process start, us>, "capacity":1024,
 "newestSeq":N, "oldestSeq":M, "after":A, "truncated":false, "nowUs":...,
 "ready":true, "live":true, "detail":"<the /ready detail>",
 "restorePath":"LOCAL_SHADOW", "restoredPosition":P,
 "appliedPosition":P, "recordedPosition":R, "internalLagBytes":R-P,
 "timeLagMs":T, "liveRecordingAlive":true,
 "supplierMemberId":1, "supplierIsLeader":false, "backupResets":0,
 "oracle":{"state":"VERIFIED", "verified":true, "verifiedPosition":V,
           "matchTotal":n, "mismatchTotal":0, "mismatchPosition":-1, "held":false,
           "lastVerdict":"EQUAL", "lastCheckPosition":V, "lastCheckUs":...},
 "fenced":null,
 "shadows":{"ALIGNED":{"position":..,"atUs":..,"bytes":..,"durationUs":..,"written":n,"failed":0},
            "STANDBY":{...}, "LOCAL":{...}},
 "events":[{"seq":N, "timeUs":..., "kind":"SHADOW_WRITE_DONE", "severity":"INFO",
            "shadowKind":"ALIGNED", "position":P, "durationUs":d, "bytes":b,
            "message":"..."}, ...]}
```

Events are newest first: those above `after`, at most `limit`. `truncated` is
true when some events above `after` are not in the answer (overwritten in the
ring, or beyond the limit). A reader polls with `after` set to the newest
sequence number it holds; when `instance` changes, the process restarted and the
numbering began again at 1. `oracle.state` is VERIFIED, UNVERIFIED, MISMATCH
(the hold), FENCED or BOOTSTRAPPING.

The lag behind the leader's commit position is not in the replica: the backup
replays the supplier member's log bounded by that member's commit counter, on
the member's host, and the commit position itself never reaches the replica.
`internalLagBytes` (recorded minus applied) and `timeLagMs` (wall clock minus
the cluster time of the last applied frame) are what the replica knows; a
monitor that reads the members subtracts `appliedPosition` from the leader's
commit position.

## Metrics

Prefixes `shadow_replica_*`, `shadow_align_*`, `shadow_oracle_*`,
`shadow_trigger_*`, `shadow_retrieved_*` and `replica_attach_*`. The ones to
alert on: `shadow_replica_fenced`, `shadow_replica_verified`,
`shadow_oracle_mismatch_total`, `shadow_oracle_other_genesis_total`,
`shadow_oracle_mismatch_latched`, `shadow_oracle_dump_incomplete`,
`shadow_align_verify_timeouts_total`, `shadow_replica_internal_lag_bytes`,
`shadow_replica_time_lag_ms`, `shadow_replica_backup_auth_rejected_total`.
`shadow_oracle_match_total` equals `shadow_align_equal_total` by definition.
Pull and re-bootstrap: `shadow_replica_backup_replay_below_start_total`,
`shadow_replica_rebootstrap_total`, `shadow_replica_rebootstrap_not_taken_total`,
and the puller's `shadow_pull_*` (`shadow_pull_total`,
`shadow_pull_bytes_total`, `shadow_pull_retries_total`,
`shadow_pull_refused_total{reason}`, `shadow_pull_source_unreachable_total`,
`shadow_pull_aborted_leader_total`, `shadow_pull_skipped_leader_total`).
Crashed writes: `shadow_replica_crashed_writes_purged_total` and the shared
`shadow_crashed_writes_purged_total` (same count).
Activity and the last write of each kind: `replica_activity_seq`,
`replica_activity_capacity`, `replica_activity_events_total{kind}`,
`shadow_replica_write_bytes_last{kind}`, `shadow_replica_write_us_last{kind}`
(hand-off to recorded), `shadow_replica_write_at_ms{kind}` (epoch ms),
`shadow_replica_write_failed_total{kind}`; the last member compare:
`shadow_oracle_last_check_position`, `shadow_oracle_last_check_at_ms`,
`shadow_oracle_last_check_equal` (1, 0, or -1 before the first).

The engine adds its own series with `ReplicaEngine.metrics()`. They come last,
from a thread of their own that a scrape waits at most 500 ms for. An
exception, a line that is no exposition line or a late answer leaves them out
of that scrape; the replica's series and its work go on, and
`shadow_replica_engine_metrics_missed_total` counts it.

Every label value is quoted, including the series of the shared counter maps
(`shadow_write_total{kind="ALIGNED"}`), which those maps name without quotes.