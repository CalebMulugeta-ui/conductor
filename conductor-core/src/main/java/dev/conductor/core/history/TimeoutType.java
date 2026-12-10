package dev.conductor.core.history;

/** Which activity timeout fired (SPEC §6.4). */
public enum TimeoutType {
    START_TO_CLOSE,
    HEARTBEAT,
    SCHEDULE_TO_CLOSE
}
