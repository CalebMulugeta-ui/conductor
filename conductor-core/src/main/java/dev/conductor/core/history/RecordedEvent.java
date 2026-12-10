package dev.conductor.core.history;

import java.time.Instant;
import java.util.Objects;

/**
 * An event as stored in history: its position ({@code seq}, contiguous from 1) and the database time
 * it was recorded. Kept separate from {@link HistoryEvent} because seq and time are assigned by the
 * store at append time, not by whoever decides the event should happen.
 */
public record RecordedEvent(long seq, Instant recordedAt, HistoryEvent event) {
    public RecordedEvent {
        if (seq <= 0) {
            throw new IllegalArgumentException("seq must be positive, was " + seq);
        }
        Objects.requireNonNull(recordedAt, "recordedAt");
        Objects.requireNonNull(event, "event");
    }
}
