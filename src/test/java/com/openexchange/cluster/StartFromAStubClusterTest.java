// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

import com.openexchange.cluster.member.ShadowRestore.Path;
import com.openexchange.cluster.member.SnapshotModeCounters.C;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Real members that start from a stub: which state each takes, and that it then holds what the others hold and goes on
 * with them. No image is copied between the members here, so every image has one producer.
 */
public class StartFromAStubClusterTest extends ShadowMembers {

    @Before
    @Override
    public void threeMembers() throws Exception {
        stubs = true;
        super.threeMembers();
    }

    private void restarted(final int id, final Path path, final boolean unproven) {
        final long applied = running().stream().filter(m -> m.id != id).mapToLong(m -> m.applied).max().orElseThrow();
        stop(id);
        start(id);
        startedFrom(id, path, unproven);
        assertTrue(members[id].applied <= applied);
        reconnect();
        send(20);
        same();
    }

    private void startedFrom(final int id, final Path path, final boolean unproven) {
        ThreeMemberCluster.await("member " + id + " to restore: " + cluster.describe(), 60_000,
                () -> restored[id] != null);
        assertEquals("member " + id, path, restored[id].path());
        assertEquals("member " + id, unproven ? 1 : 0, members[id].counters.get(C.RESTORE_UNPROVEN));
    }

    private void same() {
        assertEquals("one state: " + cluster.describe(), 1,
                running().stream().mapToLong(m -> m.applied).distinct().count());
    }

    private void imageOf(final int id) {
        ThreeMemberCluster.await("the image of member " + id, 30_000, () -> snapshotOf[id] > 0
                && members[id].imageAt == snapshotOf[id]);
    }

    /** Until every member's log starts above 0. */
    private void logCut() {
        ThreeMemberCluster.await("the log to be cut", 60_000,
                () -> running().stream().allMatch(m -> cluster.logExtent(m.id)[0] > 0));
    }

    /** The first snapshot after the genesis: one member has its image, the former leader has none and takes the log. */
    @Test(timeout = 240_000)
    public void theFirstSnapshotAfterTheGenesis() {
        running().forEach(ShadowMembers::awaitWriter);
        final int designated = designated();
        snapshot();
        imageOf(designated);
        send(30);
        final int formerLeader = leader();
        restarted(designated, Path.EQUAL, true);
        stop(formerLeader);
        reconnect();
        send(30);
        start(formerLeader);
        startedFrom(formerLeader, Path.VIRTUAL_GENESIS, false);
        send(20);
        same();
    }

    @Test(timeout = 240_000)
    public void allMembersStartTogetherAlsoWithOneServerAway() {
        running().forEach(ShadowMembers::awaitWriter);
        final int away = designated();
        snapshot();
        imageOf(away);
        send(30);
        for (int i = 0; i < members.length; i++) {
            stop(i);
        }
        cluster.reconnectClient();
        for (int i = 0; i < members.length; i++) {
            if (i != away) {
                start(i);
            }
        }
        for (final Member m : running()) {
            startedFrom(m.id, Path.VIRTUAL_GENESIS, false);
        }
        leader();
        ThreeMemberCluster.await("both to apply the log: " + cluster.describe(), 30_000,
                () -> running().stream().allMatch(m -> m.applied == 130));
        send(20);
        same();
        start(away);
        startedFrom(away, Path.EQUAL, true);
        send(20);
        same();
    }

    /** The log is cut to the newest image; later that image is older than the snapshot. */
    @Test(timeout = 240_000)
    public void withTheLogCutTheOneImageStartsTheMember() {
        running().forEach(ShadowMembers::awaitWriter);
        final int designated = designated();
        cluster.send(400, 1024);
        ThreeMemberCluster.await("the log to be applied", 30_000,
                () -> running().stream().allMatch(m -> m.applied == 500));
        snapshot();
        imageOf(designated);
        logCut();
        restarted(designated, Path.EQUAL, true);

        // a snapshot it writes no image for, in the same log segment
        assertEquals(designated, designated());
        awaitWriter(members[designated]);
        members[designated].skipWindow = true;
        snapshot();
        restarted(designated, Path.TAIL, true);
    }

    /** An image that passes its digest and still cannot be decoded is taken again at every start. */
    @Test(timeout = 240_000)
    public void anImageThatCannotBeDecodedIsTakenAgain() {
        running().forEach(ShadowMembers::awaitWriter);
        final int designated = designated();
        snapshot();
        imageOf(designated);
        stop(designated);
        for (int i = 0; i < 2; i++) {
            undecodable[designated] = 1;
            start(designated);
            ThreeMemberCluster.await("the image to fail", 60_000, () -> undecodable[designated] == 0);
            stop(designated);
            assertNull(restored[designated]);
        }
        start(designated);
        startedFrom(designated, Path.EQUAL, true);
    }
}
