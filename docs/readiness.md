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
consensus heartbeat and at most 32 fragments of an untethered consensus
subscription. This subscription is registered during service startup and closed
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
cannot establish readiness. A full fragment batch is treated as observer backlog
until the available queue is drained. The observer does not publish messages or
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
