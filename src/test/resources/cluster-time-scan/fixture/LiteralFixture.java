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
}
