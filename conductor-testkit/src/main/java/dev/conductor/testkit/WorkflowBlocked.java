package dev.conductor.testkit;

/**
 * Unwinds the workflow function when it reaches an activity whose result isn't in history yet.
 *
 * <p>Extends Error, not Exception, so a workflow's own {@code catch (Exception e)} can't swallow it.
 * Stack-unwinding is how this sequential-only testkit "suspends" a workflow; the Python SDK (M5) suspends
 * coroutines instead, which also supports parallel activities.
 */
final class WorkflowBlocked extends Error {
    WorkflowBlocked() {
        super(null, null, false, false); // no stack trace: this is control flow, not an error
    }
}
