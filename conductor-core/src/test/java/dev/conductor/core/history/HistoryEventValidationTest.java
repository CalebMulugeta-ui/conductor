package dev.conductor.core.history;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import org.junit.jupiter.api.Test;

/** Events validate their own invariants at construction, so an invalid event can never be recorded. */
class HistoryEventValidationTest {

    @Test
    void startedRequiresTypeAndQueue() {
        assertThatThrownBy(() -> new WorkflowExecutionStarted(" ", "q", null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new WorkflowExecutionStarted("T", null, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void seqReferencesMustBePositive() {
        assertThatThrownBy(() -> new WorkflowTaskStarted(0, "w"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ActivityTaskCompleted(-1, null, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ActivityTaskScheduled(0, "a", "q", null, ActivityOptions.defaults()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void attemptMustBeAtLeastOne() {
        assertThatThrownBy(() -> new ActivityTaskCompleted(5, null, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ActivityTaskFailed(5, new Failure("E", "m"), 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void failuresAreRequiredWhereTheyDescribeTheOutcome() {
        assertThatThrownBy(() -> new WorkflowExecutionFailed(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ActivityTaskFailed(5, null, 1)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void payloadRequiresJsonText() {
        assertThatThrownBy(() -> new Payload(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new Payload("  ")).isInstanceOf(IllegalArgumentException.class);
    }
}
