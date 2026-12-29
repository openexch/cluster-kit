# Shadow images (`com.openexchange.cluster.shadow`)

A shadow is an engine image at a log position `P_s`, written as one archive
recording by a producer that is not the leader (the replica, or a designated
follower). It is either an exact copy of the replicated state at `P_s` or it is
refused loudly. This page is the contract a host engine follows; the class
javadocs carry the field-level detail.

## Format

One `ExclusivePublication` on `aeron:ipc?term-length=<T>|alias=<alias>`, stream
`ShadowAlias.STREAM_ID` (4301), recorded locally by the host's archive. Replays
use `ShadowAlias.REPLAY_STREAM_ID` (4302).

```
message 0     ShadowHeader, 128 B (one 160 B frame), CRC32C over [0, 124)
message 1..n  the payload: ShadowImageBlock, 80 B, then the engine's enveloped image, in chunks of
              publication.maxMessageLength() for T
message n+1   ShadowTrailer, 64 B (one 96 B frame), offered only after every chunk is recorded
```

Alias: `oxs.v1.<engine>.c<clusterId>.g<genesisId>.p<P_s>.t<term>.r<R|F><producerId>.s<seq>.k<kind>`,
at most 128 characters. The alias is a locator; the header is the authority and
the alias must equal it. Kinds: ALIGNED (1), STANDBY (2), CADENCE (3), LOCAL (4);
the kind is an attribute of a copy, never part of its identity.

`T` (`SHADOW_TERM_LENGTH`) must be a power of two in `[64k, 16m]`; 4m is the
recommended value. Every replay of a shadow, on every host, uses the
recording's term length.

**Payload digest.** The header and trailer carry `payloadDigest`: the first 8
bytes of SHA-256 over the payload bytes as stored, the image block and the
engine envelope included.
Content agreement, the deep read and the loader compare this digest. It is never
a CRC32C: an engine image that ends with the CRC32C of what precedes it has the
same CRC32C for every image of one length (the CRC residue), so a CRC cannot
tell two self-consistent states apart. CRC32C guards only the header and trailer
bytes.

**Image block.** The first 80 bytes of the payload say what the image is an
image of: engine, cluster, genesis, log position, term, term base, cluster time,
journal flag and seq, image length. The writer seals them with the image; every
full read (deep read and loader) compares them with the header field by field,
before a host sees the image. A difference is refused as
`IMAGE_LABEL_MISMATCH(<field>): header <a>, image <b>`: the copy is CORRUPT, the
loader answers `LABEL_MISMATCH`, `shadow_image_label_mismatch_total` counts it.
The block holds no producer, seq or kind: those belong to one copy, and two
producers of one position must have one digest.

The digest has no key. The block ties a label to its image; it does not prove
who wrote the recording. A host that writes a whole consistent recording of its
own, block included, is believed.

**Version.** Header version 2. There is no reader for another version: such a
recording is listed as HEADER_INVALID with the reason
`HEADER_VERSION_UNSUPPORTED`, counted by the gauge
`shadow_catalog_version_unsupported`, and never offered to a restore.

## States

A scan classifies each recording on the shadow stream and engine prefix:
ACTIVE, TOO_SHORT, NO_TRAILER, HEADER_INVALID, TRAILER_MISMATCH,
TRAILER_VERSION_UNSUPPORTED, ALIAS_MISMATCH, ALIAS_UNPARSEABLE, SCAN_ERROR,
FOREIGN, CONFLICT, COMPLETE, VERIFIED, CORRUPT.

- COMPLETE is structural only (header window, trailer window, header and
  trailer agreement, alias).
- VERIFIED means the full read (every chunk, the payload digest and the
  trailer) passed in this process for this immutable recording. CORRUPT is
  final for the recording.
- TRAILER_VERSION_UNSUPPORTED is a trailer of a newer format version: fail
  closed, but not treated as a crashed write.
- Copies at one position (`engine, cluster, genesis, P_s`) must agree on
  content. If they disagree, every copy is CONFLICT and excluded. There is no
  winner; raise CRITICAL.

## Host obligations

1. **Only VERIFIED moves a floor or authorises a purge.** Use
   `Scan.verifiedAtOrAbove` and `Scan.verifiedNewest` for `ShadowFloor`,
   retention and `BundleCapture`. `equalAt`, `newestAtOrAbove` and
   `newestBelow` are for restore attempts only, and the loader re-verifies.
2. **Startup deep pass.** Run `ShadowCatalog.verifyAllComplete()` (or let
   `ShadowHousekeeping` run its paced startup pass) before the first purge.
   Until it finishes, and on any scan with `errors > 0`, every floor query
   answers UNKNOWN (`-1`). Do not raise the floor on UNKNOWN.
3. **Restore order.** Follow these steps, in this order. All of them are
   mandatory.
   1. `ShadowImageLoader.load` (full read, payload digest, image block).
   2. `ShadowIdentity.check` under the host's policy. STRICT is the default.
      ALLOW_UNVERIFIED_HISTORY also accepts HISTORY_UNVERIFIED.
      BOOTSTRAP_ADOPT is for replica bootstrap only.
   3. `ReplayContainer.restore`.
   4. `ShadowIdentity.matches` against the RESTORED engine. A failure discards
      the container and the engine, and counts
      `shadow_identity_crosscheck_failures_total`.
4. **Identity.** Members build `TermBaseLookup` from their `RecordingLog` term
   entries (read side). The replica builds it from the term events its reader
   saw.
5. **Producers.** Call `ShadowIdentity.requireProducible(genesisId)` before
   arming any trigger. A recorded nonce `<= 0` stops the producer.
6. **Writer startup.** Seed `initialProducerSeq = max(seq) + 1` and
   `initialLastWrittenPosition = max(P_s)` from a startup scan of this
   producer's own local copies.
7. **Self-check.** Supply a real `ShadowSelfCheck`: a scratch engine restores
   the buffer, re-serializes it and compares. `UNCHECKED_TEST_ONLY` is refused
   unless `-Doxs.shadow.unchecked=true`, which hosts never set.
8. **Threads.** Each `ShadowCatalog`, `ShadowWriter` and `ShadowImageLoader`
   instance has one owner thread. `ShadowVerdicts` is the only shared object
   and is thread-safe. Nothing in the package runs on a cluster service thread.
   The service thread only serializes and hands the buffer to
   `ShadowWriterThread`.
9. **Pull sources are an allowlist.** A point-in-time clone carries the same
   genesisId, and the kit cannot tell it apart. Never replicate an ACTIVE
   source.
10. **Drivers.** Every class takes `Aeron` and `AeronArchive` clients from its
    host and never launches a driver. `ShadowPackageScanTest` enforces this.
11. **One purge owner.** `ShadowRetention` is the only production path that
    deletes a shadow recording, one instance per archive per process
    (`ShadowPurgeCallSiteTest` holds this). An operator purge goes through the
    node endpoint into `ShadowRetention.purge`, never over the archive control
    channel.

## Stub snapshots and the purge floor

A member in stub mode writes a 64-byte `ShadowStub` inside the kit
`SnapshotEnvelope` as its service snapshot instead of the full image. The stub
names where the state lives (a local shadow plus the log); its tag `-100` is
distinct from every engine payload layout tag. `StubPeek` reads the first
service message of a snapshot recording and answers FULL, STUB or UNKNOWN.
`BundleCapture` refuses a stub-only bundle (skipped) and an UNKNOWN one (the
capture fails: the snapshot holds nothing to restore).

`ShadowFloor` is the member's purge watermark, plugged into
`SnapshotLogPruner`, whose purge (`ArchiveHousekeeping.purgeBelow`) goes to
`min(latest snapshot, floor)`:

- no snapshot: 0;
- newest snapshot group is a FULL image: `P_cm` (the snapshot's log position);
- kind unreadable, or the scan cannot answer: 0 (purge nothing);
- STUB: the log below `P_cm` is purged only when a VERIFIED shadow this node
  can restore from covers it. `SHADOW_FLOOR_MARGIN` is `previous-verified`
  (keep the log from the newest restorable shadow below the anchor) or `none`
  (prune to `P_cm` once a covering shadow exists).
- `SHADOW_ANCHOR_RULE` `two-producers` (default) or `any-verified` (CRITICAL
  at boot): under `two-producers` only an ALIGNED shadow whose payload digest
  two distinct producers wrote anchors a purge below `P_cm`. Two copies of one
  producer are one witness, and a producer's name counts only from its own
  archive (see below). One producer's shadow still restores and can be the
  margin. Covering shadows without a witness evaluate `NO_WITNESS` (purge
  nothing, `shadow_floor_no_witness_total`, `shadow_anchor_witnesses`).

**Origins.** `ShadowOrigins` records which local copies came straight from
their producer's archive: `F<id>` from the archive the members table names for
member `id` (or this member's own writer), `R<slot>` from a source that is no
member's. A copy another archive relayed restores, can be the margin, and is no
witness; one archive is one witness, whatever names it offers. The host sets the
same `ShadowOrigins` on the floor, the attestor, the alarm, the puller and the
writer; a floor without one counts no witness, a steady-state puller without one
does not start. The puller records a copy only once it accepted it. A pull that
is given up (the member leads, a timeout, a close) purges its copy, except one
the housekeeping scan verified first: that one is complete, so it is accepted
instead. A copy that counted, as a witness, a margin or a restore base, is
therefore never purged as unfinished. The record is in memory, like the
verdicts: copies an earlier process fetched, and the one a startup pull
fetched, are no witnesses, so a restarted member counts witnesses again from
the next snapshot on. A replica source is told from another by its `host:port`
text: list each archive once.

A floor lower than the log's current start is counted
`shadow_floor_regressed_total` and changes nothing on disk.

`ShadowHousekeeping` is the `SnapshotLogPruner.onWake` hook. One poll does, in
order: a catalog scan every `SHADOW_SCAN_PERIOD_MS` (100..3 600 000); at most
one deep read, paced by `SHADOW_DEEP_READ_PACE_MS` (0..3 600 000); the host's
refresh; `ShadowRetention.apply`; then a purge request when a new VERIFIED
position appeared or the floor rose. The startup pass gates purging only, not
`/ready`.

An image with dropped entries (made above the base of a later term, see "How a
member starts") frees no log, whoever made it and however many copies there
are: the catalog hides it from the floor, the pins, the marker and the witness
alarm (`ShadowCatalog.good`). The host says which terms it knows
(`DroppedState`, asked once per scan). A leader checks the terms in the other
members' markers against its own, because the member that made such an image
may not know the later term yet. While a member's own newest snapshot holds
dropped entries its floor is 0. Before a member learns of the later term it
cannot tell, and purges by its own images as always.

`ShadowRetention` keeps the `SHADOW_RETAIN_N` (1..1000) newest usable
positions plus the pins: the floor's anchor and margin shadows, every
restorable VERIFIED shadow between them, the newest VERIFIED shadow, and the
restore base, which is the newest VERIFIED position at or below `P_cm` and the
one below it, witnessed or not. The base stays pinned while the floor has no
anchor (after a restart, or with one producer). These pins are at most three
positions.

A member also keeps the newest VERIFIED position two producers computed alike,
as long as its log reaches back to it: a restore can use it with the log behind
it. While one server is away that is one position more than the ones above, on
each member at most two images of up to `SHADOW_PRODUCER_BUFFER_MB` each. It
does not hold the log: when the log is cut above it, it goes.

A member also pins for a former leader that returns
(`ShadowRetention.returningMember`). A leader holds no shadow and purges its log
behind the ones its peers hold, so an old leader that starts again needs one
from a peer at or below its own newest snapshot, however many snapshots were
taken meanwhile. The last snapshot it took as leader is at or below the base
position of the term that replaced it, and every member has the bases in its
`RecordingLog`. For each term, the newest VERIFIED position at or below its base
and the one before stay until the local log is purged past the base of the next
term; those of the newest term always stay. They outlive the term's own base
because an old leader that goes on as a follower holds no image before the first
pair of the new term is verified, and the log kept for it then starts above that
base. An unreadable `RecordingLog` or log start purges nothing in that pass.

`shadow_returning_pins` counts the positions only this pin keeps. With `E`
elections and `S` verified positions in the held log there are at most
`min(2 x (E + 1), S + 4)`: two positions without any election in the log, and
elections without a snapshot between them share their images. Below the start of
the log there are at most four: two for the newest term that began there, two for
the first term after it. A position holds one copy per producer, each at most
`SHADOW_PRODUCER_BUFFER_MB`. Above 6 positions a CRITICAL line says that many
elections and a held log keep them.

Retention never purges CONFLICT, FOREIGN, CORRUPT, HEADER_INVALID, TRAILER_MISMATCH,
TRAILER_VERSION_UNSUPPORTED, ALIAS_*, SCAN_ERROR, ACTIVE, TOO_SHORT or
NO_TRAILER copies; those are counted `shadow_retention_skipped_non_usable` and
removing them is an operator action (`force` plus a reason).

## Pulling shadows

`ShadowPuller` copies shadows from the archives in `SHADOW_PULL_SOURCES` (an
ordered allowlist of `host:port` archive control endpoints, never derived;
empty = disabled with the CRITICAL line `shadow puller disabled:
SHADOW_PULL_SOURCES is empty`; this node's own endpoint is refused). It talks
to a source only through its archive control channel: a listing, then
`replicate`. It never replays a remote recording and never reads another
process's endpoint, disk or environment.

A candidate is stopped, long enough for a header and a trailer, of this engine,
cluster and (when known) genesis, of a kind in `SHADOW_PULL_KINDS` (default
ALIGNED; widening logs CRITICAL), and not held by a usable local copy with the
same full alias. In steady state a candidate is above the newest VERIFIED
local position, with one exception: an ALIGNED at a position this node already
holds usable ALIGNED copies of, all from one producer, is pulled when another
producer wrote it. That copy is the second witness the two-producer anchor
needs. Once two producers are held at a position, nothing more is pulled there.
Positions below the newest VERIFIED one that the node never held are not
pulled. In steady state only a producer's own archive is asked for its copies: a
relayed one is left out (`shadow_pull_relayed_skipped_total`), because it would
be no witness and would hide the producer's own copy, whose alias is the same. A
startup pull takes a relayed copy too: any verified copy restores.

A copy is complete only after SYNC, or after it ended with the source's
length, and it is judged only once the local recording's stop position is
recorded. The archive signals SYNC and REPLICATE_END before the destination's
recording session closes, so a copy the catalog still lists as ACTIVE is
unknown: it is read again next pass, like SCAN_ERROR, never refused for its
content. Only a stopped, complete copy is classified by the local catalog and
verified by the deep read. A copy that reaches its bound (`SHADOW_PULL_TIMEOUT_MS`
or the startup deadline, each plus the time its size needs at 16 MiB/s) before
it was judged is a TIMEOUT.

| Class | Action |
|---|---|
| archive refusal (GENERIC with the source's text, MAX_RECORDINGS, REPLICATION_CONNECTION_FAILURE, STORAGE_SPACE) | partial purged, retried with backoff |
| INCOMPLETE (ended short, no error: the source died) | partial purged, retried |
| TIMEOUT (`SHADOW_PULL_TIMEOUT_MS`, or the startup deadline, reached before the copy was judged) | stopped, purged, retried |
| content (a complete, stopped copy that is not COMPLETE locally or reads CORRUPT) | purged; the source recording is refused for the life of the process; CRITICAL |
| CONFLICT with a local copy | kept; never anchors |

When a source archive stops mid-copy, Aeron ends the replication one of two
ways, depending on timing: the copy ends short without SYNC and without an
error (INCOMPLETE), or the source connection reports an error such as `not
connected` (an archive refusal). Both are retried with backoff. Neither is a
content refusal. A corrupt source copy can be listed for a moment by a peer
that has just pulled it (the same alias in another archive, until that peer
purges it). A puller that lists that peer may refuse it a second time, as a
second source recording. Each source recording is refused once and never
pulled again.

The CRITICAL content line tells the operator to purge the source recording on
the producer only when the copy's deep read is CORRUPT. Any other content
refusal (a structural state such as NO_TRAILER, or a copy that is not
verifiable) says not to purge it there before a deep read on the producer says
CORRUPT. A CONFLICT is kept and an operator purges one side.

A startup pull (`pullOnce`, the restore's step 3b) ends at its deadline, and the
deadline bounds every pass: no source is listed past it, a listing's connect
wait and message timeout are the period or the time left, whichever is
shorter, no replication is started past it, and the local catalog's structural
reads end by it. A read already in progress is not interrupted: a local
descriptor whose segment file is gone is answered by the archive only after its
replay connect timeout (5 s by default), so the deadline can be overrun by that
one read. A descriptor the first scan of a startup pull found SCAN_ERROR is not
read again by the later scans of the same pull (discovery, verification,
purge); recordings created after that scan, the pulled copies, are always read.
A pull that VERIFIED a copy returns without another discovery pass. A host may
hold its own catalog's unknown entries the same way (`holdUnknown`) for one
bounded caller, such as a member's restore that scans before and after its
startup pull.

Settings: `SHADOW_PULL_PERIOD_MS` 5000 (500..3 600 000),
`SHADOW_PULL_STARTUP_WAIT_MS` 60 000 (1000..86 400 000, the bound for
finding and starting a copy; a copy on its way gets the time its size needs),
`SHADOW_PULL_TIMEOUT_MS` 120 000 (1000..86 400 000),
`SHADOW_PULL_RETRY_BACKOFF_MS` 5000 (100..3 600 000, doubling to 8x, reset on
success), `SHADOW_PULL_MAX_INFLIGHT` 1 (1..3; sources per node x inflight <= 3
per source), `SHADOW_PULL_REPLICATION_ENDPOINT` and
`SHADOW_PULL_RESPONSE_ENDPOINT` (empty = `<host>:0`; set both on an isolated
host, and keep the retry backoff at or above 5 s, the source's replay linger).

The listing of a source, here and for the leader's floor below, ends within one
period and holds at most 10 000 recordings with channels of at most 4096
characters. A source outside these bounds counts as one that did not answer.

A LEADER never pulls: while the role is LEADER a pass lists and starts nothing,
and every in-flight pull is stopped and its partial copy purged.

### The leader's floor behind shadows it does not hold

A leader neither pulls nor produces, so its own floor stays where it was when
it was elected, and a follower never purges past the leader's log start: with
stable leadership no member would purge. For the current leader only, the
local-shadow rule is relaxed (`ShadowFloor.leaderRemote`):

- Every member publishes what its archive holds VERIFIED, after each catalog
  scan that can answer: one marker recording on stream 4305 whose alias is the
  whole content (`FloorAttestation`:
  `oxf.v1.<engine>.c<cluster>.g<genesis>.m<member>.a<anchor>.w<witnesses>.v<margin + 1>.t<anchorTerm>.u<marginTerm + 1>.s<seq>`).
  `a` is the newest position with VERIFIED ALIGNED copies of `w` distinct
  producers (none in CONFLICT), `v` the newest VERIFIED position below it,
  `t` and `u` the leadership terms of the two images.
  `FloorAttestor` keeps one marker per archive and retracts it when the facts
  stop holding. A listing of shadow recordings can not stand in for it: a
  listing carries no digest and no verdict, and two producers at one position
  in a listing is also what a CONFLICT looks like.
- A marker never outlives the process that verified it: at arming the
  attestor purges every marker it finds, and a host that does not build one
  calls `FloorAttestor.retractAll`.
- While it leads, `RemoteFloor` lists the markers of the other members
  (`SHADOW_PULL_SOURCES`) over their archive control channels once per pull
  period: control traffic only, nothing replicated, replayed or recorded on
  the leader. The listing never waits on the pruner thread: a source that is
  down costs one poll of its connect per wake. A marker counts only when it is
  stopped and names the member whose archive it was listed from (a marker
  that came with a copied archive directory is refused). It accepts a marker whose anchor is at or below its own P_cm
  with two witnesses under `two-producers` (one under `any-verified`); the
  floor of a marker is the anchor under margin `none`, else
  `min(anchor, margin)` (no margin shadow: 0); the remote floor is the
  holders-th largest, capped at P_cm. A marker that rests on an image with
  dropped entries counts for nothing (below).
- The purge pass applies `max(local floor, remote floor)` while this node
  leads, the newest group is a STUB and the local scan can answer. A view
  older than its age bound, or taken in an earlier leadership, feeds nothing.

The verdict is the attesting member's own (its deep reads); the leader does
not read the bytes. A leader that purged so and restarts comes back as a
follower with a stub, a log that starts above 0 and no shadow: the host's
restore pulls a shadow first and deep-reads it locally, or halts. Followers
and the replica keep the local rule.

Runbook, an old leader that was down for long: the holders keep the newest
`SHADOW_RETAIN_N` positions, so every shadow they still hold may be ABOVE the
old leader's own P_cm (it missed the snapshots taken while it was down). Its
restore then has only SKIP, which needs its money journal to reach the
shadow's journal seq; when the journal is behind, the restore halts with the
FATAL text (it never replays the purged log). Bring it back as a wiped member:
restore its cluster and archive directories from a peer (the runbook line of
the halt text), or wipe and reseed it, and set aside
(rename, never delete) any journal folder that the engine keeps outside these
directories; do not lower the snapshot with
`invalidate-latest-snapshot`, its log below the purge is gone. Counters: `shadow_leader_remote_floor_position`,
`shadow_leader_remote_holders`, `shadow_leader_remote_floor_applied_total`,
`shadow_leader_remote_listings_total`,
`shadow_leader_remote_source_unreachable_total`,
`shadow_attested_anchor_position`, `shadow_attestations_total`,
`shadow_attestations_retracted_total`, `shadow_attest_errors_total`.

Nobody pulls from the leader either. A host may pass the current leader's
archive control endpoint (`ShadowPuller.deferredSource`; a member derives it
from the leader id in the leader's own `CommitPosition` and the members table):
a discovery pass skips that source (`shadow_pull_source_skipped_leader_total`)
and lists it again once the leader changed. The comparison is a plain
`host:port` text compare, so a member entry in `SHADOW_PULL_SOURCES` must be
spelled as the cluster members table spells its archive endpoint. At boot
`ShadowPullSettings.checkSpelling` resolves every source and every member
archive endpoint: a source that names a member's endpoint under another
spelling refuses the boot (`... names member <m>'s archive endpoint <e> with a
different spelling: spell it ...`); a host that does not resolve logs CRITICAL
and is kept; the boot line classifies each source as `member <id>` or
`non-member`.

## How a member starts

A member whose snapshot is a stub takes the first of these it finds in its own
archive: an image at the snapshot, an image above it that its journals reach, an
older image and the log behind it. Without one it looks once at
`SHADOW_PULL_SOURCES`, and at last it replays the whole log, when that still
starts at 0. Images in conflict are never taken.

- **An image of one producer.** It is taken as any other, and one CRITICAL line
  says so. The gauge `restore_unproven` is 1 until this member's archive holds an
  equal image of another producer at the position it started from, or a later
  pair of which one is this member's own. A later pair of two others proves
  nothing about this member, and while the images at the start position are in
  conflict it stays 1. A member that leads writes and pulls no images, so it can
  stay 1 for long; the state check answers it at once. Two producers that started
  from the same wrong image agree with each other: neither the gauge nor the
  check sees that.
- **An image with [dropped entries](readiness.md#dropped-entries).** When a term
  after the image's term begins below its position the image is passed over
  (`HISTORY_MISMATCH`), an older one is taken instead, and it proves no start.
- **Journals that end below the image.** A replay that was cut off leaves
  journals that end where it stopped. An engine that knows that
  (`RestorableEngine.journalsEndBelow`) has the image left, and the log is
  replayed from an older image or from 0, which writes the records again. When
  nothing reaches further back the image is taken, and the engine refuses or
  accepts the hole. The match engine does not ask its journals here.
- **The limit of a replay.** `SNAPSHOT_TAIL_REPLAY_TIMEOUT_MS` (60 000) is the
  time without progress, behind an image and over the whole log: a replay that
  goes on may take as long as it needs, one that stands still ends the process.
- **An image that cannot be decoded** although its digest is right is taken
  again at every start: the member stays down until the image is purged or the
  build reads it.

## The follower producer

A cluster member in shadow mode writes an ALIGNED shadow of its own engine
image when it is the designated follower of the current term: the member whose
id follows the leader's in the static members table, wrapping
(`ProducerDesignation`). The leader id comes from the leader's own
`CommitPosition` message for the current term (`ConsensusReadiness.leader()`),
cross-checked against the log's `NewLeadershipTermEvent` when the process saw
that frame; a disagreement skips the copy with one CRITICAL line per term. A
follower restarted mid-term never replays the term's frame, so the commit wire
is the primary source and it produces at the next P_cm without an election.
Designation decides only whether this node writes a copy of its own image into
its own archive; no replicated value reads it.

With `SHADOW_PRODUCER=every-follower` there is no designation: each follower
writes at each P_cm, and the two followers of a three-member cluster are the two
producers. No replica is needed; while one of the followers is down there is no
pair. Every other rule below is the same.

The image is serialized inside the member's own `onTakeSnapshot`, after the
stub was offered, at exactly P_cm; the self-check, offer, recording and
registration run on the writer thread with its own archive client. Producer
identity is `F<memberId>`. The writer is armed once per process after the
ADOPT: the seq over header-bearing copies and header-less TOO_SHORT aliases of
this producer, the position over its usable copies only. `CrashedWriteSweep`
purges this producer's crashed writes through
`ShadowRetention.purge` (`shadow_crashed_writes_purged_total`).

Every false guard leg is a counted skip (`shadow_producer_skipped_total{reason}`),
never a fault: `not_shadow_mode`, `full_image`, `producer_none`, `skip_window`,
`not_ready`, `leader`, `leader_unknown`, `leader_mismatch`, `not_designated`,
`unarmed`, `busy`, `window_budget` (`ProducerWindowGuard`: the serialize would
fill too much of the log receiver window at the recent ingress rate, see below), `capacity` (the image does not fit
`SHADOW_PRODUCER_BUFFER_MB`; caught inside the shadow branch, the callback
returns normally). A write in flight when the node becomes LEADER is aborted
and its partial recording purged. On an external driver a driver loss halts
the member (exit 1) after the client driver timeout; a write the writer
finishes over IPC before that timeout is a normal complete copy.

Settings (`ShadowProducerSettings`, one parser; refusal text without a host
prefix): `SHADOW_PRODUCER` designated-follower | every-follower | none (none logs CRITICAL: the
two-producer anchor depends on other producers), `SHADOW_TERM_LENGTH` 4m
(64k..16m, power of two), `SHADOW_PRODUCER_BUFFER_MB` 512 (1..2047),
`SHADOW_WRITE_CONNECT_TIMEOUT_MS` 10000, `SHADOW_WRITE_OFFER_TIMEOUT_MS` 30000,
`SHADOW_WRITE_RECORD_TIMEOUT_MS` 60000 (each 1..86 400 000),
`SHADOW_PRODUCER_WINDOW_BUDGET_PCT` 50 (1..100; designated-follower only),
`SHADOW_PRODUCER_SERIALIZE_ESTIMATE_MS` 0 (0..600 000; 0: from the size of the
state),
`SHADOW_PRODUCER_RATE_WINDOW_MS` 10000 (1000..3 600 000).

After a start a member first reads back the images it holds, one per
`SHADOW_DEEP_READ_PACE_MS`, and writes none before that is done
(`shadow_producer_armed` 0, skip reason `unarmed`). With one producer started
less than that ago, the next snapshot has no pair.

### An image that outlasts the log window

While a follower serializes, it takes nothing from its log window. As long as the
log of that time fits the window, nothing is lost and no commit waits. Above it
the follower drops log that nobody sends again: it leaves the log and catches up
from the leader's archive, and commits wait when too few others are left. So an
image is skipped (`window_budget`) when it would fill too much of the window at
the rate of the last `SHADOW_PRODUCER_RATE_WINDOW_MS`: more than
`SHADOW_PRODUCER_WINDOW_BUDGET_PCT` of it with
`SHADOW_PRODUCER=designated-follower`, more than 90 % of it with
`every-follower`, where the budget setting has no effect. The time it takes is the last one measured in
this process, scaled to the size of the newest image the member holds, or
of the newest snapshot when that is a full one and newer; before the first, that
size at 200 MB/s. A size nobody knows counts as the size of the image buffer.
A slow encoding is reported in a WARNING line.

Reading and writing an image never costs the member its Aeron client: the work
serves it on the way (`LongWork`). The limits on reading, copying and recording
an image are the configured time plus the time its bytes need at 16 MiB/s
(`ImageTime`).

Beside a full snapshot the image is a copy of bytes at hand, and the member stood
still for their encoding already. That copy is always taken, and the time of the
encoding is what the next image is judged by.

Without an image the log is never cut. `OverdueImageRule` bounds that with
`SHADOW_PRODUCER=designated-follower`:

- A measured time longer than at 200 MB/s puts off one image and is then dropped, so one
  slow image never stops the next ones.
- After 2 skips in a row the third is taken. When it fits 90 % of the window,
  that is so whoever is away. A size nobody knows is judged in the same way.
- One above 90 % is not taken while another member is away or more than one
  window behind: the majority would hang on the follower that stands still. The follower asks the other
  members' archives itself (every 10 seconds, only after a skip); an answer older
  than 30 seconds, or none, counts as away.
- If that lasts, every third image is taken all the same from 70 % used of the
  volume of the member's cluster directory on.

With `SHADOW_PRODUCER=every-follower` each follower takes its image at every
snapshot while it fits 90 % of the window; each decides alone. One above that is
never taken beside a stub, because both followers would stand still at once.
After three snapshots without a pair `FullImageFallback` writes full ones, and
the copy beside each measures the encoding again. A measured time is kept until
then. When the encoding stays above 90 %, the members alternate between full
snapshots and three stubs without a pair, by the fallback's own rule for a
return. An engine in this mode must wire `FullImageFallback`: without it a
CRITICAL line comes at the first snapshot and `shadow_producer_fallback_missing`
reads 1, because nothing then bounds the log.

`shadow_producer_overdue_fitting_taken_total` counts those that fit the window,
`shadow_producer_overdue_taken_total` and
`shadow_producer_overdue_taken_disk_total` the others. Whether images arrive:
`shadow_snapshots_without_pair` (snapshots after the newest one with a verified
pair; -1 on the leader), `shadow_log_growth_bytes_per_second`,
`shadow_disk_free_bytes` and `shadow_disk_full_seconds` (free bytes over the
growth, as if nothing were cut). From 5 snapshots on, and every 5 more, a
follower prints a CRITICAL line with these numbers.

### The memory of the image buffer

A member that writes images takes `SHADOW_PRODUCER_BUFFER_MB` of direct memory
at the first wake after its genesis. `MemberShadowBoot.settings` refuses the
start when the JVM's limit (`-XX:MaxDirectMemorySize`, else the heap's limit)
less what is taken already does not hold it, and names both sizes; a replica
refuses `REPLICA_SHADOW_BUFFER_MB` in the same way. When the memory went to
something else after the start, the member writes no images but goes on purging
and reading images back: `/health` says so through
`SnapshotLogPruner.healthProblem()`, `shadow_housekeeping_failures_total` counts
every wake without the buffer, `shadow_producer_armed` stays 0, and it is tried
again, every 10 minutes at most while the memory looks short (each try is a full
garbage collection).
`shadow_producer_serialize_bytes_last` (-1: none yet) against
`shadow_producer_buffer_bytes` shows how full the buffer was.

### Full images while no pair arrives

`FullImageFallback` is for an engine that prefers a pause at each snapshot to a
log that grows while one producer is down. An engine that does not call it
writes stubs only, and its log grows until a pair arrives.

The service asks `onSnapshot` before each snapshot. When none of the member's
last 3 snapshots has a witnessed image, it writes full images, and the producer
writes its shadow beside each (otherwise no pair could form again). It returns
to stubs when the snapshot just before had a witnessed image 2 times in a row;
an older pair does not count, because the full image after it may have freed the
log it needs. A member that needs full images again within 10 snapshots of a
return must see twice as many pairs, up to 8. Inside a skip window the snapshot
is always a stub.

While two images of one position disagree, no member changes to full images, and
a member that already writes them keeps its log (`CONFLICT_HOLD`): the log shows
which image is right. A leader holds no shadows and does not see a conflict of
its followers; its followers keep their logs.

Each snapshot in this state logs one CRITICAL line, `<engine> member <id> writes
full snapshots, because no second verified image has arrived since <time>. ...
Check member <id>.`, and `snapshot_full_fallback` reads 1
(`snapshot_full_fallback_total`, `snapshot_full_fallback_pairs_needed`). The
state is per member and not persisted.

**After a start.** The engine calls `startedFrom(FULL | STUB | NOTHING)` once,
after the restore and before the first snapshot; without it the first snapshot
is refused with an exception. After `FULL` the member writes full images from
the first snapshot on and returns to stubs by the rule above: the log below that
snapshot may be gone, and a stub that finds no image would leave the member with
nothing to start from. That is a normal start: one notice line, no CRITICAL one,
and `snapshot_full_fallback` reads 1 meanwhile. When 3 snapshots pass without a
pair the CRITICAL lines begin, as after any other start. After `STUB` or
`NOTHING` it starts with stubs.

**Snapshots closer together than a pair needs.** A pair is known to every member
only after both followers have read the image back and the leader has asked their
archives: about 10 seconds with the defaults, more with a large state. Two
snapshots in a row change nothing. After three whose pairs are not known yet the
members write full images although every follower is healthy, and return to stubs
at the normal pace. So keep `SNAPSHOT_INTERVAL_MINUTES` and the time in which the
log grows by `SNAPSHOT_LOG_BYTES` well above that. In the metrics it is
`snapshot_full_fallback` 1 while `shadow_snapshots_without_pair` falls back to 0
between the snapshots.

### The floor-side witness alarm

`WitnessAlarm`, evaluated by every follower's floor after each scan under
`two-producers`: when the newest VERIFIED position holding an ALIGNED copy has
fewer than two witnesses for longer than the host's window, one CRITICAL line
per window, `no two-producer anchor for <n> min: newest ALIGNED at P=<p> has
producers [<list>]; missing kind <R (replica)|F (designated follower)>` (with
`every-follower`: `; a second follower's image is missing`), and
`shadow_floor_witness_missing{kind}` reads 1 while it holds. The first
evaluation with two producers clears it (`two-producer anchor restored: ...`).
A leader's catalog is frozen (it neither pulls nor produces), so a leader does
not evaluate; leading resets the alarm. Readiness never reads it.

## The state check on request

`StateCheck` answers one question: do these running members hold the same state?
Each member asked computes the digest of its own state at its next snapshot.
Equal digests at one position are equal state. Members that all once started
from one wrong image agree with each other; the check does not see that.

The request is a file on the member's own host,
`<cluster dir>/state-check/request`, written as `request.tmp` beside it and
renamed. It has exactly these lines, in this order, each ended by one LF:

```
format=state-check/1
id=repair-42
genesis=1234567890
not_after_epoch_ms=1798467300000
max_pause_ms=3000
write=false
```

| Key | Range |
|---|---|
| `id` | 1 to 64 of `[A-Za-z0-9-]`, a new one for each request |
| `genesis` | the genesis of the running cluster |
| `not_after_epoch_ms` | at most 15 minutes ahead |
| `max_pause_ms` | 1 to 5000 |
| `write` | `true`: a follower also writes its image at that position, designated or not. Refused on the leader |

Anything else in the file refuses it. The user the engine runs as must be able
to read it; the engine never changes or deletes it. There is no setting.

The answer is `GET /state-check` on the node endpoint, always with every key:

```
{"id":"repair-42","state":"measured","position":193216736,"term":7,
 "role":"follower","digest":"1234567890123456789","layout":7,
 "build":"1.2.3/1a2b3c4","bytes":1048576,"encodeMs":12,
 "imageWritten":true,"reason":null}
```

`state` is `idle` (no request since the start), `armed` (the next snapshot is
measured, or its digest is being computed), `measured` or `not_known`. A
`measured` or `not_known` answer does not change any more. `digest` is text, an
unsigned decimal, and there only in `measured`: it is the number
`<engine>_snapshot_image_digest` shows for an image of that position. `bytes` is
the engine image. Compare digests only when `position`, `build` and `layout` are
equal, and a `build` with `unknown` in it is not equal to anything. `reason` is
one word (`StateCheckAnswer.Reason`); with `measured` it is null or
`write_failed`.

A request is used up by the first snapshot after it was armed. A restart, a new
leader or term, the end of its time, or removing the file ends it before that.
Wait for `armed` on every member before the snapshot is asked for.
Until a new request is armed or refused the answer of the one before stands, so
look at `id` too.

The member stands still while its state is encoded, which `encodeMs` tells. A
member that writes an image at that snapshot encodes once for both. A member
that is expected to take longer than `max_pause_ms` refuses before it encodes.
It goes by its own last encoding, for an image or for a check, scaled to the
size of its state now, and keeps that time in `encode.time` in the cluster
directory for its next process: then the reason is `pause_too_long`. An encoding
for the check alone that reaches `max_pause_ms` all the same is stopped there,
with the same reason; one that also gives an image is finished. A member
that has none, or only the file of another member, assumes 200 MB/s or
`SHADOW_PRODUCER_SERIALIZE_ESTIMATE_MS`; when that is above the limit the reason
is `pause_unknown`: a guess, not a measurement. A member that does not know the
size of its state either, because it holds no image and no full snapshot, and
writes no image at that snapshot (a leader, for one) does not guess: it encodes,
and is stopped at `max_pause_ms`.
While the leader and a follower stand still together the consensus module goes on
sending heartbeats, so no election starts, and clients keep their sessions; what
they send waits. `/ready` turns stale after 5 s and `/health` answers 503 after
30 s without a duty cycle of the service: that is why `max_pause_ms` ends at 5000.
The digest, and an image `write` asked for, are the image writer's thread's work.
A check that fails is an answer without a digest and changes nothing else: the
snapshot is complete before it starts.

## Writer edge cases

- `requestAbort()` aborts only the write in flight; with none in flight it does
  nothing.
- A RECORD_TIMEOUT before the trailer leaves `producerSeq` and
  `lastWrittenPosition` unchanged, so a retry at the same `P_s` reuses the seq.
  The position is the same, so the copies group together.
- The archive session ends inside a write: that write fails. Before the trailer
  its recording is a half image (NO_TRAILER, never used) and the crashed-write
  sweep removes it; after the trailer it may be a whole image, so its position
  counts as written. Its seq is never used again. With its next session the
  writer stops the recording subscription that write left open, by its alias.
- An `ArchiveException` from `stopRecording` after a fully recorded trailer
  goes through the abort cleanup and PURGES the complete recording. That loses
  a write but never produces a wrong one, and a retry is possible.
- `ShadowWriterThread` hands every `Throwable` to the host's error handler and
  counts it in `shadow_writer_thread_errors_total`. A listener exception never
  ends the thread. An `Error` ends it: `offer` returns false and `isIdle()` is
  true.

## /dev/shm

Every replay creates one IPC publication log of `3 x T + 4 KiB`. The log is
sparse: allocated pages are the pages the replay touched. A trailer or header
window touches about 8 KiB. A full read touches at most its recording. These
logs stay on disk after the replay ends: about 1.8 s measured on Aeron 1.53 on
the development machine, for 8 window replays at `T = 4m`
(`ShadowShmBudgetTest`). The replay channel's `linger=0` does not shorten that
for IPC. A scan that finds `k` new shadows therefore leaves `2k` such logs
behind for a few seconds, which is why deep reads are paced. Budget the
allocated bytes, not one log.
