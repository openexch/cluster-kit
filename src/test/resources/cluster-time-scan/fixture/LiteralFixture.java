// Scan fixture for ClusterTimeLiteralScanTest: read as text, never compiled. Line numbers are asserted.
final class LiteralFixture {
    long expired(long now) {
        return now + 60_000L;
    }
    long converted(ClusterTime time, long now) {
        return time.plus(now, time.millis(60_000L));
    }
    long unit(long deadline) {
        return deadline + TimeUnit.SECONDS.toMillis(5);
    }
    long constant(long now) {
        return now - REPLACE_DEADLINE_MS;
    }
    long commented(long now) {
        return now; // + 60_000L
    }
    String text(long now) {
        return "now + 60000" + now;
    }
    long small(long now) {
        return now + 999;
    }
    long wall(long nowNs) {
        return nowNs + 1_000_000L;
    }
    long bound(long now) {
        return now + ClusterTime.of(TimeUnit.MICROSECONDS).millis(1);
    }
    long bucket(long logTime) {
        return logTime / 1_000L;
    }
    long replaceRearm(CoreOrder o, long deadlineMs) {
        return o.replaceDeadlineMs = deadlineMs + 10_000L;
    }
    long pending(long replaceDeadline) {
        return replaceDeadline + 1_000L;
    }
    long created(long createdAtUs) {
        return createdAtUs - 60_000_000L;
    }
    long seconds(long clusterTimeUs) {
        return clusterTimeUs / 1_000_000L;
    }
    long me(long meTimestampMs) {
        return meTimestampMs + 1_000L;
    }
    long nowMicros(long nowUs) {
        return nowUs + 5_000L;
    }
    long lastAction(long lastActionClusterTime) {
        return lastActionClusterTime + 60_000L;
    }
    long wallNanos(long deadlineNs) {
        return deadlineNs + 1_000_000L;
    }
    long duration(long ttlMs) {
        return ttlMs + 60_000L;
    }
}
