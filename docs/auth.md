# Session authentication (`com.openexchange.cluster.auth`)

One authenticator for both engines. The core engine's decisions are pinned by
the golden file `src/test/resources/auth-parity-v1.txt`
(`AuthParityGoldenTest`), captured from the core engine's earlier
authenticator at assets commit 462b98d.

## Session classes

| Code | Class | Code | Class |
|---|---|---|---|
| 1 | GATEWAY | 5 | TOOL |
| 2 | FORWARDER | 6 | TREASURY |
| 3 | BRIDGE | 7 | REPLICA |
| 4 | ADMIN | 0 | UNSET (no authority) |

Codes equal the money-schema `SessionClass` values. A code above 7 is UNSET.

## Credential (what a client presents, 38 bytes)

`[u8 version=1][u8 class][i32 keyId LE][32 B secret]`. Text form
`keyId:CLASS:secretHex`, CLASS by name (uppercased with `Locale.ROOT`) or by
decimal code, secret 64 hex digits. A challenge is answered with empty bytes;
the authenticator never challenges.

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

## Backup-style requests share one session id (Aeron 1.53)

Aeron builds every BackupQuery, HeartbeatRequest and StandbySnapshot session
with id `-1` (`SessionManager.onBackupAction`) and hands the authenticator only
that id when the session connects; the `SessionProxy` carries no credential, so
a decision cannot be bound to its request. `ClusterAuthenticator` therefore
fails closed for `-1`:

- every `-1` request is remembered, accepted or not, for a window of the
  consensus module's session timeout plus 1 s (`backupWindowMsFor`; the default
  `DEFAULT_BACKUP_REQUEST_WINDOW_MS` is 11 000 ms for Aeron's 10 s default
  timeout), which outlives Aeron's own pending session; handing out a principal
  does not shorten it;
- at most `MAX_BACKUP_REQUESTS` (1024) are remembered; past that every `-1`
  session is rejected until the window clears;
- a `-1` session is authenticated only when exactly one `-1` request is in the
  window, that request presented a valid credential and its principal was not
  handed out yet; anything else rejects, and the backup retries;
- a forger can delay the backup by one window; it can never receive a
  principal minted for another request.

Operational consequence: at most one backup-style session per window succeeds
on a member, so the matching engine backup's query interval
(`BACKUP_INTERVAL_SEC`, default 60 s in `ClusterBackupApp`) must exceed the
session timeout plus 1 s.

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
