package io.oxmq.watchdog;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shared daemon schedulers for OxMQ background tasks.
 * <p>
 * Separates blocking Redis I/O watchdogs (lock renewal, stalled-job checks, relay heartbeats)
 * from lightweight non-blocking timeout timers (per-job execution deadlines) so slow Redis
 * calls can never head-of-line-block job timeout interrupts.
 */
public final class WatchdogScheduler {

    private static final AtomicInteger IO_THREAD_COUNTER = new AtomicInteger(1);
    private static final AtomicInteger TIMER_THREAD_COUNTER = new AtomicInteger(1);

    private static final ScheduledExecutorService IO_SCHEDULER = Executors.newScheduledThreadPool(
            Math.max(2, Math.min(4, Runtime.getRuntime().availableProcessors())),
            r -> {
                Thread t = new Thread(r, "oxmq-watchdog-" + IO_THREAD_COUNTER.getAndIncrement());
                t.setDaemon(true);
                return t;
            }
    );

    private static final ScheduledExecutorService TIMEOUT_SCHEDULER = Executors.newScheduledThreadPool(
            Math.max(1, Math.min(2, Runtime.getRuntime().availableProcessors())),
            r -> {
                Thread t = new Thread(r, "oxmq-timeout-" + TIMER_THREAD_COUNTER.getAndIncrement());
                t.setDaemon(true);
                return t;
            }
    );

    private WatchdogScheduler() {}

    /**
     * Returns the shared scheduler for periodic blocking Redis I/O watchdogs.
     */
    public static ScheduledExecutorService sharedScheduler() {
        return IO_SCHEDULER;
    }

    /**
     * Returns the dedicated lightweight timer scheduler for in-memory job execution timeouts.
     */
    public static ScheduledExecutorService timeoutScheduler() {
        return TIMEOUT_SCHEDULER;
    }
}
