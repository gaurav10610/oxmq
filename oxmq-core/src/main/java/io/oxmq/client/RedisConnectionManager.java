package io.oxmq.client;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.pubsub.RedisPubSubListener;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import java.io.Closeable;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages Lettuce Redis client instances, connections, reference-counted Pub/Sub subscriptions,
 * and clean shutdown lifecycle.
 */
public class RedisConnectionManager implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(RedisConnectionManager.class);

    private final RedisClient redisClient;
    private final boolean ownsClient;
    private final ReentrantLock connectionLock = new ReentrantLock();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Map<String, Set<RedisPubSubListener<String, String>>> channelListeners = new ConcurrentHashMap<>();
    private volatile StatefulRedisConnection<String, String> commandConnection;
    private volatile StatefulRedisConnection<String, byte[]> binaryConnection;
    private volatile StatefulRedisPubSubConnection<String, String> pubSubConnection;

    private static final io.lettuce.core.codec.RedisCodec<String, byte[]> BINARY_CODEC =
            io.lettuce.core.codec.RedisCodec.of(io.lettuce.core.codec.StringCodec.UTF8, io.lettuce.core.codec.ByteArrayCodec.INSTANCE);

    public RedisConnectionManager(String redisUri) {
        this(RedisClient.create(RedisURI.create(Objects.requireNonNull(redisUri, "redisUri must not be null"))), true);
    }

    public RedisConnectionManager(RedisURI redisUri) {
        this(RedisClient.create(Objects.requireNonNull(redisUri, "redisUri must not be null")), true);
    }

    public RedisConnectionManager(RedisClient redisClient) {
        this(redisClient, false);
    }

    public RedisConnectionManager(RedisClient redisClient, boolean ownsClient) {
        this.redisClient = Objects.requireNonNull(redisClient, "redisClient must not be null");
        this.ownsClient = ownsClient;
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("RedisConnectionManager is already closed");
        }
    }

    public boolean isClosed() {
        return closed.get();
    }

    /**
     * Gets or creates a reusable stateful command connection.
     */
    public StatefulRedisConnection<String, String> getCommandConnection() {
        ensureOpen();
        if (commandConnection == null || !commandConnection.isOpen()) {
            connectionLock.lock();
            try {
                ensureOpen();
                if (commandConnection == null || !commandConnection.isOpen()) {
                    commandConnection = redisClient.connect();
                }
            } finally {
                connectionLock.unlock();
            }
        }
        return commandConnection;
    }

    /**
     * Creates a new dedicated stateful command connection (useful for blocking operations or independent threads).
     */
    public StatefulRedisConnection<String, String> createDedicatedConnection() {
        ensureOpen();
        return redisClient.connect();
    }

    /**
     * Gets or creates a reusable binary command connection (String keys, byte[] values) for BullMQ Lua scripts.
     */
    public StatefulRedisConnection<String, byte[]> getBinaryConnection() {
        ensureOpen();
        if (binaryConnection == null || !binaryConnection.isOpen()) {
            connectionLock.lock();
            try {
                ensureOpen();
                if (binaryConnection == null || !binaryConnection.isOpen()) {
                    binaryConnection = redisClient.connect(BINARY_CODEC);
                }
            } finally {
                connectionLock.unlock();
            }
        }
        return binaryConnection;
    }

    /**
     * Creates a new dedicated stateful binary command connection.
     */
    public StatefulRedisConnection<String, byte[]> createDedicatedBinaryConnection() {
        ensureOpen();
        return redisClient.connect(BINARY_CODEC);
    }

    /**
     * Convenience method to get synchronous Redis commands.
     */
    public io.lettuce.core.api.sync.RedisCommands<String, String> sync() {
        return getCommandConnection().sync();
    }

    /**
     * Convenience method to get asynchronous Redis commands.
     */
    public io.lettuce.core.api.async.RedisAsyncCommands<String, String> async() {
        return getCommandConnection().async();
    }

    /**
     * Gets or creates a reusable Pub/Sub connection.
     */
    public StatefulRedisPubSubConnection<String, String> getPubSubConnection() {
        ensureOpen();
        if (pubSubConnection == null || !pubSubConnection.isOpen()) {
            connectionLock.lock();
            try {
                ensureOpen();
                if (pubSubConnection == null || !pubSubConnection.isOpen()) {
                    pubSubConnection = redisClient.connectPubSub();
                }
            } finally {
                connectionLock.unlock();
            }
        }
        return pubSubConnection;
    }

    /**
     * Registers a listener on a shared Pub/Sub channel using reference counting so closing
     * one worker or relay never unsubscribes sibling listeners sharing this manager.
     */
    public void subscribeChannel(String channel, RedisPubSubListener<String, String> listener) {
        Objects.requireNonNull(channel, "channel must not be null");
        Objects.requireNonNull(listener, "listener must not be null");
        StatefulRedisPubSubConnection<String, String> conn = getPubSubConnection();
        connectionLock.lock();
        try {
            ensureOpen();
            Set<RedisPubSubListener<String, String>> listeners =
                    channelListeners.computeIfAbsent(channel, k -> new CopyOnWriteArraySet<>());
            boolean first = listeners.isEmpty();
            listeners.add(listener);
            conn.addListener(listener);
            if (first) {
                try {
                    conn.sync().subscribe(channel);
                } catch (RuntimeException e) {
                    listeners.remove(listener);
                    conn.removeListener(listener);
                    if (listeners.isEmpty()) {
                        channelListeners.remove(channel, listeners);
                    }
                    throw e;
                }
            }
        } finally {
            connectionLock.unlock();
        }
    }

    /**
     * Unregisters a listener from a shared Pub/Sub channel, only issuing Redis {@code UNSUBSCRIBE}
     * when the last listener on that channel is removed.
     */
    public void unsubscribeChannel(String channel, RedisPubSubListener<String, String> listener) {
        if (channel == null || listener == null) {
            return;
        }
        connectionLock.lock();
        try {
            StatefulRedisPubSubConnection<String, String> conn = pubSubConnection;
            if (conn != null) {
                conn.removeListener(listener);
            }
            Set<RedisPubSubListener<String, String>> listeners = channelListeners.get(channel);
            if (listeners != null) {
                listeners.remove(listener);
                if (listeners.isEmpty()) {
                    channelListeners.remove(channel, listeners);
                    if (conn != null && conn.isOpen() && !closed.get()) {
                        try {
                            conn.sync().unsubscribe(channel);
                        } catch (Exception e) {
                            log.debug("Error unsubscribing from channel {}: {}", channel, e.getMessage());
                        }
                    }
                }
            }
        } finally {
            connectionLock.unlock();
        }
    }

    public RedisClient getRedisClient() {
        return redisClient;
    }

    public RedisClient getClient() {
        return redisClient;
    }

    public StatefulRedisPubSubConnection<String, String> createDedicatedPubSubConnection() {
        ensureOpen();
        return redisClient.connectPubSub();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        connectionLock.lock();
        try {
            channelListeners.clear();
            closeQuietly(commandConnection, "command connection");
            commandConnection = null;
            closeQuietly(binaryConnection, "binary connection");
            binaryConnection = null;
            closeQuietly(pubSubConnection, "PubSub connection");
            pubSubConnection = null;
            if (ownsClient) {
                try {
                    redisClient.shutdown();
                } catch (Exception e) {
                    log.warn("Error shutting down RedisClient", e);
                }
            }
        } finally {
            connectionLock.unlock();
        }
    }

    private void closeQuietly(AutoCloseable closeable, String label) {
        if (closeable == null) {
            return;
        }
        try {
            if (closeable instanceof StatefulRedisConnection<?, ?> c && !c.isOpen()) {
                return;
            }
            if (closeable instanceof StatefulRedisPubSubConnection<?, ?> c && !c.isOpen()) {
                return;
            }
            closeable.close();
        } catch (Exception e) {
            log.warn("Error closing {}", label, e);
        }
    }
}
