// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster.member;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.cluster.log.ShadowEngine;
import com.openexchange.cluster.shadow.ShadowHeader;
import com.openexchange.cluster.shadow.ShadowIdentitySource;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import org.agrona.DirectBuffer;

import java.util.function.Supplier;

/**
 * The live engine of a member while {@link ShadowRestore} restores it, on the service thread inside {@code onStart}:
 * the applier the member's callbacks use, plus what the restore needs around it.
 */
public interface RestorableEngine {

    /** The member's applier; restored or started from genesis once. */
    ShadowEngine applier();

    /** The live engine's replicated identity values. */
    ShadowIdentitySource identity();

    /** The build of this member; a tail refuses a term event of a build it is not compatible with. */
    MemberCompat compat();

    /** Until the first replayed frame the engine's position is the image's. */
    void stampLogPosition(long logPosition);

    /** True once an entry failed to apply; a term event is not applied after that. */
    boolean failed();

    /** The engine's own check of a restored image against its header: null when it holds, else the failure text. */
    String postRestoreWitness(ShadowHeader header);

    /** The size of the restored state for the restore line, for example {@code orders=12 accounts=3}. */
    String describeState();

    /** True for an error that already names the halt it causes: the restore passes it on as it is. */
    boolean namesItsOwnHalt(RuntimeException failure);

    /** From here the engine's events are counted and dropped, until the returned handle is closed. */
    DroppedEvents dropEvents();

    /** The events a tail replay produced and nobody received; closing puts the live event writers back. */
    interface DroppedEvents extends AutoCloseable {
        long events();

        long bytes();

        @Override
        void close();
    }

    /**
     * An engine with a second journal that its images do not name in the header: false when the local one is behind
     * the image, so a skip over it would leave a hole. Asked after the image is loaded and before it is restored.
     */
    default boolean skipSafe(final Aeron aeron, final AeronArchive archive, final long genesisId,
                             final DirectBuffer image, final int length, final long shadowPosition) {
        return true;
    }

    /** A state a restore found and could take, before the engine is touched. */
    record Candidate(Aeron aeron, AeronArchive archive, long genesisId, ShadowRestore.Path path, ShadowHeader header,
                     DirectBuffer image, int length) {
        /** False when {@link #image} is null: the candidate was judged by its header alone. */
        public boolean loaded() {
            return image != null;
        }
    }

    /**
     * Whether what this member already journaled goes with {@code state}: null when it does, else the error that says why
     * not and what to do. A refused skip gives way to an older image and this member's log; the error is thrown only when
     * there is none. A refused image at the snapshot's own position is thrown at once.
     *
     * <p>No default: an engine whose journals cannot disagree with an image says so in its own words.</p>
     */
    RuntimeException refusesState(Candidate state);

    /**
     * Whether this member's journals end below {@code state} although it wrote them: a replay that was writing them again
     * ended early, or the end of a journal was lost. A replay of the log that reaches further back writes the records
     * again, so an image at the snapshot or below it is left for that. It is taken all the same when this member has no
     * such replay, and then {@link #stateLoaded} decides. False for a member that never wrote these records.
     *
     * @param state       loaded, at or below this member's snapshot
     * @param journalTail as in {@link LoadedState}
     */
    default boolean journalsEndBelow(final Candidate state, final Supplier<JournalTail.Result> journalTail) {
        return false;
    }

    /**
     * The state a restore loaded. On {@link ShadowRestore.Path#VIRTUAL_GENESIS} it is the empty one.
     *
     * @param overSecondJournal the skip was taken over the journal of {@link #skipSafe}, which is behind the state
     * @param journalTail       reads the end of this member's own journal, within the restore's time and read budget; a
     *                          read that ran out of time goes on where the one before stopped
     */
    record LoadedState(Aeron aeron, AeronArchive archive, long genesisId, ShadowRestore.Path path,
                       boolean overSecondJournal, Supplier<JournalTail.Result> journalTail) {
    }

    /**
     * Once per restore, on every path: the state is loaded and matches its header, and nothing of the log behind it was
     * replayed. The replay writes the journal records above this state again; one at or below it that this member does
     * not hold is lost for good, so this is where the journals are compared with it. What it throws reaches the service
     * as it is.
     *
     * <p>No default: an engine without such a check says so in its own words, and none can forget it.</p>
     */
    void stateLoaded(LoadedState state);
}
