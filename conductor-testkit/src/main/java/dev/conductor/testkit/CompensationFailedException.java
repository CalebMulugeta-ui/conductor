package dev.conductor.testkit;

import java.util.List;

/** Thrown by {@link Saga#compensate()} when one or more compensations failed for good. */
public class CompensationFailedException extends RuntimeException {
    private final List<ActivityFailedException> failures;

    CompensationFailedException(List<String> activityTypes, List<ActivityFailedException> failures) {
        super(describe(activityTypes, failures));
        this.failures = List.copyOf(failures);
    }

    public List<ActivityFailedException> failures() {
        return failures;
    }

    private static String describe(List<String> types, List<ActivityFailedException> failures) {
        StringBuilder message = new StringBuilder("compensation failed:");
        for (int i = 0; i < types.size(); i++) {
            message.append(' ').append(types.get(i)).append(" (").append(failures.get(i).getMessage()).append(')');
        }
        return message.toString();
    }
}
