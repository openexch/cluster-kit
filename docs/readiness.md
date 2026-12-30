# Node readiness evidence

`/health` tracks service duty-cycle activity, including idle cycles. `/ready`
requires service application evidence and a live, active consensus module with
its election closed. A role transition alone cannot establish readiness.

Request shape: `/health`, `/ready` and `/metrics` answer only `GET` of exactly
that path with no query and no body. Another method is 405 (`Allow: GET`),
another path (`/healthz`, `/health/x`) is 404, a query (`/ready?verbose=1`, a
bare `?` included) or a body is 400, and none of them reads the probe.

## HTTP workers and CPU placement

Each `NodeEndpoint` shares four daemon workers and 16 queue slots across all
routes, including the replica's `/activity`. When both are full, the JDK server
closes the excess connection before a handler runs. A probe can therefore see
a connection failure even when the node is live.

Before upgrading a member or replica, reserve separate physical cores for HTTP
on the host. Set `CPU_SET` for the Match or Core launcher and `NODE_HTTP_CPU_SET`
for the endpoint in the host environment. For example, on a machine where
logical CPUs 0 and 1 share a core and CPUs 2 through 7 use other cores:

```text
CPU_SET=2-7
NODE_HTTP_CPU_SET=0-1
```

Check the host topology with `lscpu -e=CPU,CORE,SOCKET` first. Keep the HTTP
set off every engine and external media driver on that host. Include both
sets in the unit or container's allowed CPUs, then use the launcher's
`taskset` to narrow the JVM to the engine set. The environment variable
takes precedence over `-Dnode.http.cpu.set`. Use comma-separated CPU numbers
and inclusive ranges.

At startup a temporary platform thread checks the inherited mask and the
process leader's mask against the HTTP CPUs and their SMT siblings. Only that
temporary thread changes its affinity, using `/usr/bin/taskset` on its own
Linux thread ID. It checks the effective mask before creating the server.
The JDK dispatcher, timers and four workers inherit the HTTP mask. The kit
does no affinity work per request and never changes an engine thread's mask.

All idle modes require this setting. Without it, or if isolation cannot be
verified, `NodeEndpoint.start` throws before binding. This makes the health
and readiness probes unavailable. Members log the failure and replica startup
propagates it. Verify Linux procfs, sysfs CPU topology, permission to run
`taskset` and probe availability before rolling out. Keep the CPU assignments
stable while running. The JVM heap, GC and supplier data are still shared.

These routes are unauthenticated. Restrict the listener to trusted probes,
scrapers and operators with a firewall or network policy. Slow clients can
still occupy all four workers. Limit connections and request and response
times at the proxy or use the [JDK 21 HTTP server settings](https://docs.oracle.com/en/java/javase/21/docs/api/jdk.httpserver/module-summary.html)
at JVM startup. For example, these options cap connections at 64, limit the
request line and headers to 16 KiB, and allow five seconds to receive headers
and body and ten seconds to send the response.

```text
-Djdk.httpserver.maxConnections=64
-Dsun.net.httpserver.maxReqHeaderSize=16384
-Dsun.net.httpserver.maxReqTime=5000
-Dsun.net.httpserver.maxRspTime=10000
```

The options affect every JDK HTTP server in the process. Size them for the
largest expected scrape. The kit leaves them to the launcher.

## Consensus evidence

`ConsensusReadiness` reads the already-open `ConsensusModule.Context`. In Aeron
1.53.0, ordinary background work follows log application, but `idle()` can also
reenter background work before a callback returns. Engines must suppress consensus
observation during such reentry: `Cluster.logPosition()` is set before the callback
and is not completion evidence while that callback is still running. Both engines
guard their application callbacks and publish observations only after return.
Both local consensus commit and received leader commit positions use that same
cluster log byte space. The counter registration ID, leadership term, election
count and remote image source fence observations. A changed fence, role,
regressed position or unavailable source withdraws proof.

Sampling is limited to once per 10 ms; the remaining duty cycles only update
liveness and observe the role. Sampling reads local memory, the existing mapped
consensus heartbeat and everything that has arrived on an untethered consensus
subscription, for at most about 200 us (a sample that runs out of time gives no
proof and the next one goes on). It reads to the end because an untethered
reader that is a whole window behind stops the sender until the media driver
lets it go. This subscription is registered during service startup and closed
on termination. Poll performs no registration, counter scan, blocking query,
file mapping or wait. Defaults are:

- service liveness age below 30 s;
- readiness observation, consensus heartbeat and leader commit message age below 5 s;
- application lag at most 64 KiB;
- an applied, previously observed committed checkpoint less than 1 s old.

A checkpoint remains the target until applied. This permits bounded lag under
continuous load without requiring equality with a constantly moving commit
counter. In an idle cluster, observing the same applied checkpoint with a fresh
consensus heartbeat renews the proof. Missing information never becomes ready.
`needsReseed` is terminal for the current process; it cannot be cleared by
subsequent ticks or role observations. The reseed itself also sets aside
(renames, never deletes) any journal folder that the engine keeps outside the
member's cluster and archive directories.

The local commit counter does not expose the follower's highest leader-notified
commit. A follower therefore also observes Aeron's existing `CommitPosition`
messages on its own configured consensus endpoint and stream. It requires a
known remote member, the current closed-election term, a fresh image source,
and an applied checkpoint bounded by the larger local/leader commit. Old terms,
regressed positions, conflicting leaders in one term and missing subscriptions
cannot establish readiness. A checkpoint counts only once the observer has read
to the end of what has arrived. The observer does not publish messages or
change membership, snapshots, retention or the application wire schema.

The observer also keeps the leader member id from the decoded `CommitPosition`.
`ConsensusReadiness.leader()` returns `{term, leaderMemberId, position}` only on
a FOLLOWER with a closed election, for the current term and a known member; it
is null after `leader-checkpoint-unavailable`, during an election, on a LEADER
and for an older term. Readiness verdicts do not read it; hosts use it for
node-local decisions (the follower producer's designation, the puller's
leader-source skip).

This shares Aeron's configured consensus transport trust boundary; it adds no
independent peer authentication. A leader uses its local quorum commit evidence.
A rollout must still compare independently observed member checkpoints and stop
when the recovering member has not applied the observed leader checkpoint.

The HTTP body includes role, recovery reason, source, term, election count,
applied/commit/checkpoint positions and observation ages. Status and body are
computed from the same published observation. On followers, `commit` is the
larger local/observed-leader bound; `consensusAgeMs` conservatively includes the
age of that leader message. An instantaneous remote position remains unknowable
between messages; the declared freshness and lag bounds apply.

Source contracts:
[service agent](https://github.com/aeron-io/aeron/blob/1.53.0/aeron-cluster/src/main/java/io/aeron/cluster/service/ClusteredServiceAgent.java),
[consensus agent](https://github.com/aeron-io/aeron/blob/1.53.0/aeron-cluster/src/main/java/io/aeron/cluster/ConsensusModuleAgent.java).

## Dropped entries

`DroppedEntries` ends a member whose state holds entries that are not in the
cluster's log. It needs only what the member has itself:

> A member that learns of a later term whose base position is below the
> position it has applied holds entries that the cluster dropped.

An equal position is an ordinary change of leader. Two sources are read:

- the terms in the recording log, every 50 ms, at every term event and before
  every snapshot and image. This alone decides;
- Aeron's report that it cut the log, as the early sign: from then on the
  service applies nothing more until the recording log was read.

The report is recognised by its text. With another text the first source still
ends the member before it writes a snapshot.

A filed term need not have begun at its base. A leader-elect files its term, and
names its base to the others, before it writes the term's event. When it gives
the election up in between, the term before goes on at that position. A member
passes such a term over only when it saw that itself: since this process started
its own log (`archive` beside the cluster directory) got an entry of an earlier
term at that base (`OwnLog`). It writes `not-begun/1` with the recording, the
term, the base and the entry's term into the mark first, because a restart
applies the same entries again. In doubt the filed term counts: for what was in
the log before the start and was not cut since, for an archive or a line that cannot be read or
written, and for a copy of the log (a replica's). When Aeron reports a cut, the
archive's catalog says where the log ends now, whatever term the cut was in.
Bytes at or above the end in the catalog are left of a cut and say nothing. The
reported end is compared in the same way.

The start rule and the start from an image do not read these lines. A snapshot or
an image from the short stretch behind such a base is refused, and the member
starts from an older one and applies the log over it.

`MemberDroppedEntries` is what a member runs. At a finding `/ready` is 503
(`recovery=needs-reseed:dropped-entries`), no snapshot and no image is written
or handed over, the state check has no answer, one line starts with
`CRITICAL`, `dropped-entries.mark` in the cluster directory gets a line, and
the process ends with exit code 1. The member asks nobody first. A wrong member
does not vote, also when that costs the majority.

The next start uses the newest snapshot that is good and the log after it. A
newer one that is not good is marked invalid in the recording log, as
`ClusterTool invalidate-latest-snapshot` does; its entry and its recordings
stay. When no snapshot is good and the log does not begin at 0, the archive boot
refuses with `NEEDS_REPAIR_DROPPED_ENTRIES`, and when the mark file cannot be read
with `NEEDS_REPAIR_DROPPED_ENTRIES_MARK`. It refuses with the first of the two
also when a process that started below the base found the same term and base
again: the member's own log still has these entries, and another start would
apply them once more. The engine then calls
`MemberDroppedEntries.holdForRepair`: `/health` is 200, `/ready` is 503 with
`recovery=needs-repair:dropped-entries`, nothing of Aeron runs. Only a repair
ends that: it makes the member again from another one.

The member's own log counts as the cluster's only up to the base of the finding
(`LogExtent.clusterEnd`) until the service gets the event of the later term. The
log is cut by then, and the mark gets the line `cut/1` before anything of that
term is applied. A member that cannot write it ends. `ready/1` follows when the
member is ready again.

Until the member is ready again its `/ready` text carries `dropped-entries=`
with the positions. In that time it reads the `/ready` of the others once a
second, for an alarm only: when too few are left for a majority it logs one
`CRITICAL` line with the positions, and `<engine>_dropped_entries_no_majority`
is 1. `_open` is 1 from the finding until the member is ready, `_found` counts
the findings of this directory.

Limits:

- It looks at the member's state and log only, not at what the member sent or
  wrote elsewhere before.
- States that differ although the logs are equal are the
  [state check](shadow.md#the-state-check-on-request)'s subject.
- With archive file sync level 0 a cut of the log is not forced to the disk, and
  the mark is. After a loss of power make such a member again from another one.
- A member that starts from a snapshot copied from another member gets `cut/1`
  only at its next term event. Ended before that, its next start can refuse the
  snapshot; make it again from another one then.
- A finding can still be made on a member whose state is right:
  - It ended after its log went on behind the base of a term that did not begin
    and before the next look, at most about 50 ms later, wrote the line. No later
    process can tell these entries from dropped ones. The next one finds them, the
    one after it finds them again, and then the member needs a repair.
  - A leader that has such a term in its recording log makes it cut its log
    there. It ends once and starts from an older snapshot.
  - It starts with a snapshot from behind such a base and has none older than the
    base. It needs a repair.
- A replica has no hold for a repair: when the mark in its `BASE_DIR` cannot be
  read, it fails with that error.
