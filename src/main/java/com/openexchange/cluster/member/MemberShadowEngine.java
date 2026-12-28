// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.shadow.ShadowSelfCheck;

/**
 * What an engine gives a member's shadow mode beside its live state: its id, its name, a self-check and its journal.
 * The live state is {@link RestorableEngine}. Nothing here is called on the service thread.
 */
public interface MemberShadowEngine {

    /** {@code ShadowHeader.ENGINE_CORE} or {@code ENGINE_MATCH}. */
    int engineId();

    /** The engine's short name, lower case: the metric prefix ({@code <name>_restore_path}) and part of thread names. */
    String name();

    /** The writer thread's round trip through a scratch engine. @param logPrefix the prefix of its lines */
    ShadowSelfCheck selfCheck(String logPrefix);

    /** A fresh memory of the local journal's tail; one per owner thread. */
    JournalTail.Memory journalTail();
}
