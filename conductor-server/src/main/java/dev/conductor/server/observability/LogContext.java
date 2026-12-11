package dev.conductor.server.observability;

import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.MDC;

/**
 * Puts correlation ids into the logging MDC for a block of code, and restores what was there before on
 * close. With structured (JSON) logging, every MDC entry becomes a field of each log line (SPEC §8):
 * {@code workflow_id}, {@code task_id}, and the trace id, so a log search can jump to the trace.
 *
 * <pre>
 *   try (LogContext ignored = LogContext.with("workflow_id", id)) { ... }
 * </pre>
 * Restoring (rather than removing) matters because scopes nest: a transition runs inside a worker report
 * that already set {@code task_id}. The MDC is per thread, which fits a thread (virtual or not) per
 * request; work handed to another thread must set its own.
 */
public final class LogContext implements AutoCloseable {

    public static final String WORKFLOW_ID = "workflow_id";
    public static final String TASK_ID = "task_id";
    /** Micrometer Tracing's MDC key, so ids set here and by an active span land in the same field. */
    public static final String TRACE_ID = "traceId";

    private final Map<String, String> previous = new LinkedHashMap<>();

    private LogContext() {
    }

    /** Alternating keys and values; a null value leaves that key untouched. */
    public static LogContext with(String... keysAndValues) {
        LogContext scope = new LogContext();
        for (int i = 0; i + 1 < keysAndValues.length; i += 2) {
            String key = keysAndValues[i];
            String value = keysAndValues[i + 1];
            if (value == null) {
                continue;
            }
            scope.previous.put(key, MDC.get(key));
            MDC.put(key, value);
        }
        return scope;
    }

    @Override
    public void close() {
        previous.forEach((key, value) -> {
            if (value == null) {
                MDC.remove(key);
            } else {
                MDC.put(key, value);
            }
        });
    }
}
