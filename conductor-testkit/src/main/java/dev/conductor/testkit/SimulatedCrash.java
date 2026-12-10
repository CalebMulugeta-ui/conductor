package dev.conductor.testkit;

/** Unwinds a poller thread whose worker has just "died". An Error so activity code can't catch it. */
final class SimulatedCrash extends Error {
    SimulatedCrash() {
        super("simulated worker crash", null, false, false);
    }
}
