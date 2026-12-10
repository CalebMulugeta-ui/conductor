package dev.conductor.testkit;

/**
 * Decides whether a worker should crash at a {@link FaultSite}. Called from poller threads, so
 * implementations must be thread-safe.
 */
@FunctionalInterface
public interface FaultInjector {

    FaultInjector NONE = site -> false;

    boolean shouldCrash(FaultSite site);
}
