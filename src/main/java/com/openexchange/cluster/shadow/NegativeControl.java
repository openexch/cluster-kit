// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.shadow;

/**
 * The rules the shadow negative controls switch off, one at a time, through package-private constructors only:
 * every public constructor and method runs with none of them. A kit test in this package passes a set; nothing outside
 * the package can reach it. Each control must make its test fail with the named text (C6).
 */
enum NegativeControl {
    /** Completeness by the length equation instead of the trailer rule (3.3 (3)). */
    TRAILER_RULE_REPLACED_BY_LENGTH_EQUATION,
    /** One logical shadow per recording instead of per position (6.2 step 4). */
    DEDUPE_BY_RECORDING,
    /** A disagreeing position keeps its newest recording usable instead of excluding every copy. */
    CONFLICT_NEWEST_WINS,
    /** The group key includes producer and kind, so cross-producer disagreement is two shadows. */
    GROUP_KEY_INCLUDES_PRODUCER_AND_KIND,
    /** The structural cache is keyed by recording id only, not by the descriptor. */
    STRUCTURAL_CACHE_BY_RECORDING_ID,
    /** A CORRUPT verdict is ignored by the next scan. */
    CORRUPT_CLEARED_BY_SCAN,
    /** {@code INVALID_POSITION} on the trailer window is mapped to SCAN_ERROR instead of NO_TRAILER. */
    INVALID_POSITION_AS_SCAN_ERROR,
    /** {@code purge} decides on the last scan instead of a fresh one. */
    PURGE_ON_STALE_SCAN,
    /** The self-check runs after the first offer. */
    SELF_CHECK_AFTER_FIRST_OFFER,
    /** No one-shadow-per-position-per-producer check (W2). */
    MONOTONE_CHECK_OFF,
    /** A cursor with unknown fields is accepted (W0). */
    CURSOR_CHECK_OFF,
    /** An {@code ArchiveException} at W6 is relabelled UNEXPECTED. */
    ARCHIVE_EXCEPTION_RELABELLED,
    /** The writer accepts {@code genesisId <= 0} (W1). */
    GENESIS_CHECK_OFF,
    /** The writer computes the payload digest with CRC32C again (the pre-amendment format). */
    DIGEST_AS_CRC32C,
    /** The floor precondition off: every newest group is read as a full image, so a stub is pruned to P_cm. */
    FLOOR_PRECONDITION_OFF,
    /** The floor ignores {@code SHADOW_FLOOR_MARGIN} and prunes to P_cm. */
    FLOOR_MARGIN_IGNORED,
    /** The margin shadow is taken over all VERIFIED, not over the restorable ones. */
    FLOOR_MARGIN_OVER_ALL_VERIFIED,
    /** Covering is the newest VERIFIED {@code >= P_cm} only ({@code verifiedAtOrAbove}). */
    FLOOR_NEWEST_COVERING_ONLY,
    /** The floor reads usable (COMPLETE) shadows instead of VERIFIED ones. */
    FLOOR_READS_USABLE,
    /**
     * Every skip-safe VERIFIED shadow above P_cm counts as restorable, not only the one SKIP tries
     * ({@code newestAtOrAbove(P_cm + 1)}).
     */
    FLOOR_SKIP_ANY_ABOVE,
    /** Retention purges CONFLICT copies like usable ones (deletion picks a winner). */
    RETENTION_PURGES_CONFLICT,
    /** Retention does not pin the floor's anchor position (the witnessed pair is purged like any other). */
    RETENTION_ANCHOR_PIN_OFF,
    /** Retention does not pin the restore base at or below P_cm: without an anchor only the newest is pinned. */
    RETENTION_BASE_PIN_OFF,
    /** Retention does not pin the newest position two producers computed alike. */
    RETENTION_PAIR_PIN_OFF,
    /** Retention does not pin the base of a leader that left at an election the log still reaches back to. */
    RETENTION_RETURN_PIN_OFF,
    /** A term's pin for a former leader ends at the term's own base, not at the next term's. */
    RETENTION_RETURN_PIN_OWN_BASE,
    /** Unreadable terms count as no terms, and the pass purges. */
    RETENTION_UNREADABLE_TERMS_PURGE,
    /** A full newest image is pruned to P_cm although two images of one position disagree. */
    FLOOR_CONFLICT_HOLD_OFF,
    /** The floor's anchor rule is read as any-verified whatever the setting says. */
    ANCHOR_RULE_IGNORED,
    /** Witnesses are counted per recording instead of per distinct producer. */
    WITNESS_BY_RECORDING,
    /** Copies of any kind witness an anchor, not only ALIGNED ones. */
    ANCHOR_ANY_KIND,
    /** Puller: a copy that ended without SYNC and short of the source is judged for content. */
    INCOMPLETE_AS_CONTENT,
    /** Puller: an ACTIVE source recording (stop position NULL) is a candidate. */
    PULL_ACTIVE_ALLOWED,
    /** Puller: an archive refusal is counted as a corrupt copy and the source refused for the process. */
    PULL_RETRY_AS_CONTENT,
    /** Puller: a content refusal is retried with backoff instead of refusing the source recording. */
    PULL_CONTENT_AS_RETRY,
    /** Puller: the leader gate is off (the leader lists and pulls). */
    LEADER_GATE_OFF,
    /** Puller: the leader gate skips new pulls but lets in-flight ones finish. */
    LEADER_FINISHES_INFLIGHT,
    /** Puller: discovery dedupes by producer and seq instead of the full alias. */
    DEDUPE_BY_SEQ,
    /** Puller: discovery dedupes against every local copy, evidence states included. */
    DEDUPE_AGAINST_EVIDENCE,
    /** Puller: every kind is a candidate whatever {@code SHADOW_PULL_KINDS} says. */
    PULL_KINDS_ANY,
    /**
     * Puller: steady-state discovery skips every position at or below the newest VERIFIED one, a second producer's
     * ALIGNED at a held position included (the second witness is never pulled).
     */
    WITNESS_PULL_OFF,
    /** Producer window guard: the window leg always produces. */
    WINDOW_GUARD_OFF,
    /** Crashed-write sweep: another producer's crashed copies are swept too. */
    SWEEP_OTHER_PRODUCERS,
    /** Puller: the current leader's archive endpoint is listed and pulled from like any source. */
    LEADER_SOURCE_SKIP_OFF,
    /** Puller: at one rank and position a candidate being retried goes before one never tried (source order only). */
    UNTRIED_FIRST_OFF,
    /** Pull settings: a source spelled differently from a member's archive endpoint passes the boot check. */
    SOURCE_SPELLING_CHECK_OFF,
    /** Witness alarm: no floor-side line and no gauge, whatever the witnesses. */
    WITNESS_ALARM_OFF,
    /** Leader floor: the remote floor applies whatever the role (a follower purges behind shadows it does not hold). */
    REMOTE_FLOOR_ANY_ROLE,
    /**
     * Leader floor: the remote floor applies whatever the local evaluation says (no snapshot, a newest group whose
     * kind is unreadable, a local scan that cannot answer).
     */
    REMOTE_FLOOR_PRECONDITION_OFF,
    /** Leader floor: one attested producer anchors under {@code two-producers}. */
    REMOTE_FLOOR_ONE_WITNESS,
    /** Leader floor: the margin is ignored (the remote floor is the attested anchor). */
    REMOTE_FLOOR_MARGIN_IGNORED,
    /** Leader floor: an attested anchor above this node's P_cm is accepted (a restore would need SKIP). */
    REMOTE_FLOOR_ANCHOR_ABOVE_PCM,
    /** Leader floor: a view older than the age bound still feeds the floor. */
    REMOTE_FLOOR_STALE_VIEW,
    /** Leader floor: a marker of another cluster, another genesis or of this member itself is accepted. */
    REMOTE_FLOOR_FOREIGN_ACCEPTED,
    /** Attestor: a scan that cannot answer (errors, startup pass not done) is attested from. */
    ATTEST_UNKNOWN_SCAN,
    /** Attestor: COMPLETE copies count like VERIFIED ones. */
    ATTEST_READS_USABLE,
    /** Leader floor: a marker counts whatever member's archive it was listed from (a copied peer marker counts). */
    REMOTE_FLOOR_SOURCE_UNBOUND,
    /** Leader floor: a marker whose recording is not stopped counts. */
    REMOTE_FLOOR_ACTIVE_ACCEPTED,
    /** Attestor: a marker found at arming (written by an earlier process) is kept until the first known scan. */
    ATTEST_KEEPS_STALE,
    /** Deep read: the block inside the digested payload is not compared with the header. */
    IMAGE_LABEL_UNCHECKED,
    /** Witness rule: a producer's name counts whatever archive its copy came from. */
    WITNESS_ORIGIN_IGNORED
}
