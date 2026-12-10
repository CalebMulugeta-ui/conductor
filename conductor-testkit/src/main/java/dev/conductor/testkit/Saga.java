package dev.conductor.testkit;

import dev.conductor.proto.v1.ActivityOptions;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * The saga pattern (SPEC §6.6) as plain workflow code: after each step succeeds, register the activity
 * that undoes it; if a later step fails, {@link #compensate()} runs the registered undos newest-first.
 *
 * <p>No engine support is needed. Compensations are ordinary activities, so each one gets durable
 * retries, and a crash halfway through compensating resumes at the next undo on replay (the finished ones
 * return their recorded results). The list itself needs no persistence either: replay rebuilds it by
 * re-running the same {@code addCompensation} calls.
 *
 * <pre>{@code
 * Saga saga = new Saga(ctx);
 * try {
 *     String booking = ctx.executeActivity("bookFlight", req);
 *     saga.addCompensation("cancelFlight", booking);
 *     ctx.executeActivity("chargeCard", req);
 * } catch (ActivityFailedException e) {
 *     saga.compensate();
 *     throw e;
 * }
 * }</pre>
 */
public final class Saga {

    private record Compensation(String activityType, String inputJson, ActivityOptions options) {
    }

    private final WorkflowContext ctx;
    private final Deque<Compensation> compensations = new ArrayDeque<>();

    public Saga(WorkflowContext ctx) {
        this.ctx = ctx;
    }

    public void addCompensation(String activityType, String inputJson) {
        addCompensation(activityType, inputJson, null);
    }

    public void addCompensation(String activityType, String inputJson, ActivityOptions options) {
        compensations.push(new Compensation(activityType, inputJson, options));
    }

    /**
     * Runs every registered compensation, newest first, each with its own retry policy. A compensation
     * that fails for good doesn't stop the rest (leaving a charge un-refunded because releasing a
     * reservation failed would be worse); the failures are reported together afterwards.
     *
     * @throws CompensationFailedException if any compensation finally failed
     */
    public void compensate() {
        List<String> failedTypes = new ArrayList<>();
        List<ActivityFailedException> failures = new ArrayList<>();
        while (!compensations.isEmpty()) {
            Compensation c = compensations.pop();
            try {
                ctx.executeActivity(c.activityType(), c.inputJson(), c.options());
            } catch (ActivityFailedException e) {
                failedTypes.add(c.activityType());
                failures.add(e);
            }
            // WorkflowBlocked (an Error) propagates: the workflow suspends here and replay resumes here.
        }
        if (!failures.isEmpty()) {
            throw new CompensationFailedException(failedTypes, failures);
        }
    }
}
