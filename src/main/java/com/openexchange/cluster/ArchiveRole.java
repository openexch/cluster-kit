// SPDX-License-Identifier: Apache-2.0
package com.openexchange.cluster;

/**
 * Which archive {@link ArchiveBoot} prepares. The name is written into the format marker and every log line; a member
 * role also has a cluster directory whose recording log names the log recording and the snapshots the recovery plan
 * loads.
 */
public enum ArchiveRole {
    CORE("core", true),
    MATCH("match", true),
    /** The settlement journal archive: its file sync level never goes below 1. */
    MATCH_JOURNAL("match-journal", false),
    REPLICA("replica", false),
    STAGING("staging", false);

    private final String text;
    private final boolean member;

    ArchiveRole(final String text, final boolean member) {
        this.text = text;
        this.member = member;
    }

    public String text() {
        return text;
    }

    /** A cluster member's archive: the recording log decides which recording is the log and which are snapshots. */
    public boolean member() {
        return member;
    }

    static ArchiveRole ofText(final String text) {
        for (final ArchiveRole r : values()) {
            if (r.text.equals(text)) {
                return r;
            }
        }
        return null;
    }

    @Override
    public String toString() {
        return text;
    }
}
