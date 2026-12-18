package io.oxmq.model;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Retention policy for completed and failed jobs in Redis.
 * Matches BullMQ's keepJobs { count, age, limit } specification.
 */
public class KeepJobs {

    private final int count;
    private final long ageSeconds;
    private final int limit;

    public KeepJobs() {
        this(-1, 0L, 1000);
    }

    @com.fasterxml.jackson.annotation.JsonCreator
    public KeepJobs(
            @com.fasterxml.jackson.annotation.JsonProperty("count") Integer count,
            @com.fasterxml.jackson.annotation.JsonProperty("age") Long age,
            @com.fasterxml.jackson.annotation.JsonProperty("limit") Integer limit) {
        this.count = count != null ? count : -1;
        this.ageSeconds = age != null ? age : 0L;
        this.limit = (limit != null && limit > 0) ? limit : 1000;
    }

    public KeepJobs(int count, long ageSeconds) {
        this(count, ageSeconds, 1000);
    }

    public static KeepJobs count(int count) {
        return new KeepJobs(count, 0L);
    }

    public static KeepJobs age(Duration age) {
        long seconds = 0L;
        if (age != null && !age.isNegative() && !age.isZero()) {
            seconds = Math.max(1L, age.toSeconds());
        }
        return new KeepJobs(-1, seconds);
    }

    public static KeepJobs of(int count, Duration age) {
        long seconds = 0L;
        if (age != null && !age.isNegative() && !age.isZero()) {
            seconds = Math.max(1L, age.toSeconds());
        }
        return new KeepJobs(count, seconds);
    }

    public static KeepJobs of(int count, Duration age, int limit) {
        long seconds = 0L;
        if (age != null && !age.isNegative() && !age.isZero()) {
            seconds = Math.max(1L, age.toSeconds());
        }
        return new KeepJobs(count, seconds, limit);
    }

    public static KeepJobs removeImmediately() {
        return new KeepJobs(0, 0L);
    }

    public int getCount() {
        return count;
    }

    public long getAgeSeconds() {
        return ageSeconds;
    }

    public int getLimit() {
        return limit;
    }

    public Map<String, Object> toMap() {
        Map<String, Object> map = new HashMap<>();
        if (count >= 0) {
            map.put("count", count);
        } else if (ageSeconds > 0) {
            // BullMQ moveToFinished treats omitted count as keep-all-within-age (never 0, which deletes immediately)
            map.put("count", -1);
        }
        if (ageSeconds > 0) {
            map.put("age", ageSeconds);
        }
        if (limit > 0) {
            map.put("limit", limit);
        }
        return map;
    }
}
