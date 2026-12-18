package io.oxmq.rate;

import io.lettuce.core.RedisException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.oxmq.lua.LuaScriptManager;
import java.time.Duration;

/**
 * Atomic fixed-window rate limiter backed by Redis using BullMQ's canonical {@code :limiter} key.
 */
public class RateLimiter {

    private static final String ACQUIRE_LUA =
            "local key = KEYS[1]\n" +
            "local max = tonumber(ARGV[1])\n" +
            "local dur = tonumber(ARGV[2])\n" +
            "if not max or max <= 0 or not dur or dur <= 0 then return 1 end\n" +
            "local current = tonumber(redis.call('GET', key) or '0')\n" +
            "if current >= max then\n" +
            "  local ttl = redis.call('PTTL', key)\n" +
            "  if ttl < 0 then\n" +
            "    redis.call('PEXPIRE', key, dur)\n" +
            "  end\n" +
            "  return 0\n" +
            "end\n" +
            "local nextVal = redis.call('INCR', key)\n" +
            "if nextVal == 1 then\n" +
            "  redis.call('PEXPIRE', key, dur)\n" +
            "end\n" +
            "return 1";

    private final StatefulRedisConnection<String, String> connection;
    private final String limiterKey;
    private final String[] keys;
    private final int max;
    private final String maxString;
    private final long durationMs;
    private final String durationString;
    private volatile String cachedSha;

    public RateLimiter(StatefulRedisConnection<String, String> connection, LuaScriptManager scriptManager,
                       String queuePrefix, int max, Duration duration) {
        this.connection = connection;
        this.limiterKey = queuePrefix + ":limiter";
        this.keys = new String[]{this.limiterKey};
        this.max = max;
        this.maxString = String.valueOf(max);
        this.durationMs = duration != null ? duration.toMillis() : 0L;
        this.durationString = String.valueOf(this.durationMs);
    }

    /**
     * Atomically checks and consumes one token from the current rate-limit window.
     *
     * @return true if token was acquired and execution is allowed, false if rate limited
     */
    public boolean tryAcquire() {
        if (max <= 0 || durationMs <= 0) {
            return true;
        }
        Long allowed;
        String sha = cachedSha;
        var sync = connection.sync();
        try {
            if (sha != null) {
                allowed = sync.evalsha(sha, ScriptOutputType.INTEGER, keys, maxString, durationString);
            } else {
                sha = sync.scriptLoad(ACQUIRE_LUA);
                cachedSha = sha;
                allowed = sync.evalsha(sha, ScriptOutputType.INTEGER, keys, maxString, durationString);
            }
        } catch (RedisException e) {
            if (e.getMessage() != null && e.getMessage().contains("NOSCRIPT")) {
                allowed = sync.eval(ACQUIRE_LUA, ScriptOutputType.INTEGER, keys, maxString, durationString);
            } else {
                throw e;
            }
        }
        return allowed != null && allowed == 1L;
    }

    public long getRemainingTtlMs() {
        Long pttl = connection.sync().pttl(limiterKey);
        return (pttl != null && pttl > 0) ? pttl : 0L;
    }

    public int getMax() {
        return max;
    }

    public long getDurationMs() {
        return durationMs;
    }
}
