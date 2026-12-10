package dev.conductor.server.scan;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * A periodic database scan that runs on every engine node (the lease reaper, the timer firer). Scanners
 * need no leader election: each found item is re-checked under its workflow's row lock, so two nodes
 * handling the same item is harmless (the second finds nothing to do). For efficiency the lock is taken with
 * SKIP LOCKED ({@code EventStore.tryTransition}): a node steps over a workflow another node is handling
 * instead of queueing behind it, so N nodes split the due work rather than all walking it in lockstep.
 *
 * <p>Started and stopped with the Spring context, so a node stops scanning before its connection pool
 * closes.
 */
public abstract class BackgroundScanner implements SmartLifecycle {

    private final Logger log = LoggerFactory.getLogger(getClass());
    private final String name;
    private final Duration interval;
    private ScheduledExecutorService scheduler;

    protected BackgroundScanner(String name, Duration interval) {
        this.name = name;
        this.interval = interval;
    }

    /** One pass. Public so tests can drive scans deterministically instead of waiting for the schedule. */
    public abstract void runOnce();

    @Override
    public void start() {
        long intervalMs = interval.toMillis();
        scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name(name).daemon().factory());
        scheduler.scheduleWithFixedDelay(this::runSafely, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private void runSafely() {
        try {
            runOnce();
        } catch (RuntimeException e) {
            // Never let an exception escape: it would cancel the schedule and silently stop all scanning.
            log.warn("{} pass failed", name, e);
        }
    }

    @Override
    public void stop() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            try {
                scheduler.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return scheduler != null && !scheduler.isShutdown();
    }
}
