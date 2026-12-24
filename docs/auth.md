# Session authentication (`com.openexchange.cluster.auth`)

One authenticator for both engines. The core engine's decisions are pinned by
the golden file `src/test/resources/auth-parity-v1.txt`
(`AuthParityGoldenTest`), captured from the core engine's earlier
authenticator at assets commit 462b98d.

## Trust model

The cluster network and every host with access to a cluster's ingress are trusted. Aeron traffic is neither
encrypted nor signed per message. This is by design, for latency.

Login is authenticated: a cluster session, an archive session and a backup query each prove a key before they are
admitted (below). The proof does not encrypt or sign what follows.

For a deployment this means:

- Engines belong on a private network, together with every process that connects to them. Only the gateway faces
  users.
- Each port is open only to the hosts that need it: [matching engine](https://github.com/openexch/match/blob/main/deploy/README.md#network-and-trust),
  [core](https://github.com/openexch/core/blob/main/deploy/README.md#ports), [cluster-tools](https://github.com/openexch/cluster-tools/blob/main/deploy/README.md#network-and-trust), [gateway](https://github.com/openexch/gateway/blob/main/deploy/README.md#network-and-trust).
- A member's HTTP endpoint (`/health`, `/ready`, `/metrics`) asks for no credential.

## Session classes

| Code | Class | Code | Class |
|---|---|---|---|
| 1 | GATEWAY | 5 | TOOL |
| 2 | FORWARDER | 6 | TREASURY |
| 3 | BRIDGE | 7 | REPLICA |
| 4 | ADMIN | 8 | PRICE |
| 9 | PROJECTOR | 0 | UNSET (no authority) |

Codes equal the money-schema `SessionClass` values. A code above 9 is UNSET.

## Normal cluster sessions (v2)

Use `ClusterAuthenticator.forSessions` on the consensus module and
`ClusterCredentials.sessionSupplier()` on the Java client. The C++ client
uses the same frames. Multi-byte integers are little-endian.

1. The client sends a six-byte hello containing version 2 (u8), class (u8)
   and key id (i32). The server checks the class against its key table.
2. The server sends the eight ASCII bytes `OE-AUTH2`, the six hello bytes,
   the Aeron session id (i64) and 32 fresh random bytes.
3. The client returns the 32-byte HMAC-SHA256 of those 54 bytes using the
   configured secret. The server verifies the proof for that pending
   session before authenticating the original principal.

A login ends in one of these ways:

| What happens | Result |
|---|---|
| the right proof arrives | authenticated |
| a wrong proof or an empty answer arrives | counted (`wrongProofCount`, `emptyAnswerCount`); the login stays open for the right one |
| 3 s after the first wrong proof, still no right one (`WRONG_PROOF_GRACE_MS`) | rejected; further wrong proofs neither shorten nor extend this |
| the session timeout plus 1 s after the connect request | rejected, whatever arrived meanwhile |
| 1024 newer logins are pending (`DEFAULT_MAX_PENDING`) | the oldest is dropped (`pendingDroppedCount`) and rejected; logins past their time leave first |

These times run on the process's monotonic clock. A wall clock that is set back
or forward while a login is pending neither ends it nor keeps it open.

A client with a wrong secret is therefore told so after 3 s, inside the 5 s
connect timeout of Aeron's clients. A client that waits less sees a timeout.

The session path rejects v1 and has no automatic downgrade. Deploy compatible
clients and members together. Session establishment authenticates the client.
It does not encrypt traffic or authenticate the server. The existing principal,
session registration and order formats are unchanged.

## Archive sessions

Archive control sessions use the same three steps in their own domain: the
challenge starts with `OE-ARCH2` instead of `OE-AUTH2`, so a proof for one
never answers the other. Use `ClusterAuthenticator.forArchive` on the archive
and `ClusterCredentials.archiveSupplier()` on the client. A login ends as in
the table above; the archive's own connect timeout (5 s by default) ends it
earlier when no answer comes at all.

`ArchiveAccess` is the authenticator and the authorisation service of one
archive (a fresh instance per archive context). It admits two kinds of
session and rejects every other one at connect:

- the owner: the process's own clients, presenting an owner credential
  (`ArchiveAccess.newOwnerCredential()`: a tag and 32 random bytes drawn in
  the process, configured nowhere; `ArchiveAccess.ownerSupplier(...)` on the
  client). The owner may send any request. The credential travels in the
  connect request on the media driver's control stream, so the driver
  directory is the boundary: no other process may share the driver.
- readers: a remote session proving a key of the reader class through the
  `OE-ARCH2` challenge. A hello of another class, an unknown key, the v1
  static credential or a wrong proof is rejected. A reader may send only
  `ArchiveAccess.READ_ACTIONS`: the archive id and keep-alive of its own
  session, the recording listings (`ListRecordings`, `ListRecordingsForUri`,
  `ListRecording`), the recording position, and a replay (`Replay`,
  `BoundedReplay`), which is everything a replication asks of its source
  archive. Every other request is refused with `UNAUTHORISED_ACTION`: start,
  stop or extend a recording, truncate, purge, delete, detach, attach or
  migrate segments, replicate into the archive, stop a replay or every
  replay, a replay token.

The replica archive is built this way (`ReplicaContexts.archive`) with
REPLICA as the reader class; see [replica.md](replica.md#archive-access).

## Backup queries

Backup-style requests to the consensus module (BackupQuery, and with them
HeartbeatRequest and StandbySnapshot) take the same three steps in a third
domain: the challenge starts with `OE-BKUP2`. Use
`ClusterCredentials.backupSupplier()` as the `ClusterBackup.Context`
credentials supplier; `ClusterAuthenticator.forSessions` judges them.

1. The query carries the six-byte hello in its `encodedCredentials`.
2. The member sends the challenge (`OE-BKUP2`, the hello, the session id -1
   as i64, 32 fresh random bytes) on the query's response channel.
3. The backup returns the HMAC-SHA256 in a ChallengeResponse on the consensus
   channel. The member authenticates the session it sent that challenge to,
   once; a proof never answers another challenge.

Aeron gives every backup-style request the same session id, so sessions are
challenged [one at a time](#backup-style-requests-share-one-session-id-aeron-154).
The key id and secret never travel; a network observer sees the hello, one
challenge and its proof. What the observer can still do:

- delay a backup: each other query that is connected and unanswered costs it up
  to 500 ms, so four in a row outlast the backup's 2 s response timeout, and the
  backup retries;
- relay: send its own query, pass the challenge to the backup's consensus
  channel and copy the backup's answer back. This needs both injection and
  reading on the cluster network, and wins one BackupResponse: the member
  list with endpoints, the log recording id, term and position, and the
  snapshot recordings. A BackupResponse carries no secret and no archive
  right; reading the log still needs an archive proof. The engines'
  authorisation lets REPLICA send BackupQuery only, so a relayed session
  cannot send StandbySnapshot.

Session establishment authenticates the backup; it does not encrypt the
response, which still needs separate transport protection.

## Local configuration

The text form is `keyId:CLASS:secretHex`, with CLASS by name (uppercased
with `Locale.ROOT`) or decimal code and a 64-digit hex secret.
`ClusterCredentials.encode()` is the 38-byte local frame
`[u8 version=1][u8 class][i32 keyId LE][32 B secret]` that carries a key
between local processes. No authenticator accepts it: a session or backup
query presenting it is rejected before any challenge.
`AuthKeyTable.authenticate` checks a process's own configured key against
its own table at boot; no session path calls it.

## Principal (what the authenticator mints; rides SessionOpen)

`[u8 1][u8 class][u8 flags][u8 reserved][i32 identity LE][u16 count LE][i64 userId LE x count]`,
at most 4096 bytes (Aeron's principal limit), so at most 510 ids. Flags 1 = any
user (count 0); flags 0 = 1..510 ascending unique ids. Decode ignores the
reserved byte and flag bits 1-7 and maps anything malformed to `NONE`.
`ClusterPrincipal.classCodeOf(bytes)` reads the class in place with no
allocation.

## Key table

Entries separated by `;`, each `keyId:CLASS:secretHex:identity:users=...`:

- blank identity means identity = keyId;
- the users field is mandatory: `users=*` is the only any-user form,
  `users=a|b|...` lists 1..510 unique decimal ids;
- a missing users field, an empty `users=`, a blank id, `*` mixed with ids, a
  class outside the engine policy, an id list under a policy without user
  scope, a duplicate keyId or a secret that is not 32 bytes fails the whole
  load at boot.

A refusal of a key table entry or a credential names the setting, the entry
position, the keyId (only once it parsed as an int and the entry's secret field
is exactly 64 hex digits; otherwise a separator broken inside an all-digit
stretch of the secret would make the keyId field a piece of it), the field's
position and name and the expected form. Examples:

- `ME_AUTH_KEYS entry 2 (keyId 7): field 2 (session class) BRIDGE is not
  allowed by the match policy (allowed [...])`
- `CORE_AUTH_KEYS entry 2: field 2 (session class) is not a known class;
  expected a name or code of one of [GATEWAY(1), ...]`
- `CORE_AUTH_KEYS entry 3: field 1 (keyId) is not an int32; expected a decimal
  int`

It never contains any text of the value, and it chains no cause: with the
fields in the wrong order the secret sits where another field is expected, and
the refusal is printed at boot.

Minimal entry: `7:ADMIN:<64 hex digits>::users=*`. An absent or empty table
rejects every session.

## Backup-style requests share one session id (Aeron 1.54)

Aeron builds every BackupQuery, HeartbeatRequest and StandbySnapshot session
with id `-1` (`SessionManager.onBackupAction`) and hands the authenticator only
that id when the session connects, is challenged and answers; the
`SessionProxy` carries no credential, so a decision cannot be bound to its
request through Aeron's API. `ClusterAuthenticator` reads the session object
behind Aeron's proxy instead (a private field of the Aeron version in `pom.xml`;
another shape refuses the boot) and gives one session at a time the turn:

- only the session with the turn is challenged, and only it can be
  authenticated. The others wait without an answer until Aeron's session timeout;
  the kit stores nothing for them;
- the turn ends when the session proves its key (authenticated), 1 s after a
  wrong proof without the right one (`BACKUP_WRONG_PROOF_GRACE_MS`), or after
  the session timeout plus 1 s (`backupWindowMsFor`; the default
  `DEFAULT_BACKUP_REQUEST_WINDOW_MS` is 11 000 ms). The last two reject;
- a request does not say which session it became, so the session is asked for
  each key id a request named in that time, REPLICA keys first. A replica
  answers a challenge for another key with an empty answer
  (`emptyAnswerCount`), so the next key is asked for when an answer arrives, or
  after 500 ms without one (`BACKUP_ANSWER_MS`). At most one entry per
  configured key is kept. When none was named, the session is rejected;
- while another session waits, the turn also ends when an answer is 500 ms late,
  whatever the number of keys, or 500 ms after a proven session's response
  channel is gone (`backupTurnsLostCount`);
- a backup accepts only the response to its own last answer. A session that was
  asked for further keys before its right proof arrived is authenticated once it
  answered those too, at the latest 750 ms after the proof
  (`BACKUP_LAST_ANSWER_MS`).

Two replicas with different keys that query one member at the same moment are
both answered inside the 2 s response timeout up to a round trip of about
340 ms; a single replica, with another key remembered, up to about 460 ms.

Two backups, or two queries of one backup, inside the session timeout are both
answered. Aeron credits an answer to the last-listed challenged session, so a
query sent right after the backup's that takes its challenge first and then
drops its channel can cost the backup one try.

## Engine policies

The key table and the client credential are read from their environment
variables only: a system property would put the secrets in the process
arguments, visible in `ps`. A set key-table property (`-Dcore.auth.keys`,
`-Dmatch.auth.keys`) is refused by `AuthKeyTable.fromEnvironment`, a set
credential property (`-Dcore.auth.credential`, `-Dmatch.auth.credential`) by
`ClusterCredentials.requireFromEnvironment` (`BundleCapture.run` exits 78);
both refusals are an `IllegalStateException` that names the property and the
variable, never a value, and the engines turn either into exit 78.

| | core | match |
|---|---|---|
| Key table | `CORE_AUTH_KEYS` (environment only) | `ME_AUTH_KEYS` (environment only) |
| Client credential | `CORE_AUTH_CREDENTIAL` (environment only) | `ME_AUTH_CREDENTIAL` (environment only) |
| Classes | 1..7 | GATEWAY, FORWARDER, ADMIN, REPLICA |
| User scope | `users=*` or an id list | `users=*` only |
| Consensus-module authorisation | Aeron default | `ClassAuthorisationService`: REPLICA may send BackupQuery; every other class and action is denied |

The policies are defined in `CoreAuth` (core-common) and `MatchAuth`
(match-cluster).

## Related helpers

- `SnapshotImageReader.readFully`: polls a snapshot image to end of stream,
  drains what came with it, throws when the image closes first.
- `TermTimerId.of(base, term)`: `base + max(0, term) * 1_000_000`, the
  per-leadership-term timer id.
