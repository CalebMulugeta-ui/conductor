package dev.conductor.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    private static final double NO_JITTER = 0.5;  // random 0.5 -> factor exactly 1.0
    private static final double MIN_JITTER = 0.0; // factor 0.8
    private static final double MAX_JITTER = 1.0; // factor 1.2

    private final RetryPolicy policy = new RetryPolicy(
            Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), 0, List.of());

    @Test
    void delayGrowsExponentiallyFromTheInitialInterval() {
        assertThat(policy.delayAfter(1, NO_JITTER)).isEqualTo(Duration.ofSeconds(1));
        assertThat(policy.delayAfter(2, NO_JITTER)).isEqualTo(Duration.ofSeconds(2));
        assertThat(policy.delayAfter(3, NO_JITTER)).isEqualTo(Duration.ofSeconds(4));
        assertThat(policy.delayAfter(4, NO_JITTER)).isEqualTo(Duration.ofSeconds(8));
    }

    @Test
    void delayIsCappedAtTheMaximumInterval() {
        assertThat(policy.delayAfter(5, NO_JITTER)).isEqualTo(Duration.ofSeconds(10));
        assertThat(policy.delayAfter(500, NO_JITTER)).isEqualTo(Duration.ofSeconds(10)); // no overflow
    }

    @Test
    void jitterSpreadsDelaysByPlusOrMinusTwentyPercent() {
        assertThat(policy.delayAfter(2, MIN_JITTER)).isEqualTo(Duration.ofMillis(1600));
        assertThat(policy.delayAfter(2, MAX_JITTER)).isEqualTo(Duration.ofMillis(2400));
    }

    @Test
    void jitterIsAppliedAfterTheCapSoCappedRetriesStillSpreadOut() {
        // Without this, every long-failing activity would retry exactly every maximumInterval, in lockstep.
        assertThat(policy.delayAfter(50, MIN_JITTER)).isEqualTo(Duration.ofSeconds(8));
    }

    @Test
    void zeroMaximumAttemptsMeansUnlimited() {
        assertThat(policy.shouldRetry(1_000, "IOException")).isTrue();
    }

    @Test
    void retriesStopAfterMaximumAttempts() {
        RetryPolicy three = new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), 3, List.of());

        assertThat(three.shouldRetry(1, "E")).isTrue();
        assertThat(three.shouldRetry(2, "E")).isTrue();
        assertThat(three.shouldRetry(3, "E")).isFalse(); // attempt 3 was the last allowed
    }

    @Test
    void nonRetryableErrorTypesAreNeverRetried() {
        RetryPolicy p = new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(10), 0,
                List.of("InvalidApiKey"));

        assertThat(p.shouldRetry(1, "InvalidApiKey")).isFalse();
        assertThat(p.shouldRetry(1, "RateLimited")).isTrue();
    }

    @Test
    void defaultsMatchTheSpec() {
        assertThat(RetryPolicy.DEFAULT.initialInterval()).isEqualTo(Duration.ofSeconds(1));
        assertThat(RetryPolicy.DEFAULT.backoffCoefficient()).isEqualTo(2.0);
        assertThat(RetryPolicy.DEFAULT.maximumInterval()).isEqualTo(Duration.ofSeconds(100));
        assertThat(RetryPolicy.DEFAULT.maximumAttempts()).isEqualTo(3);
    }

    @Test
    void invalidPoliciesAreRejected() {
        assertThatThrownBy(() -> new RetryPolicy(Duration.ZERO, 2.0, Duration.ofSeconds(1), 0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetryPolicy(Duration.ofSeconds(1), 0.5, Duration.ofSeconds(1), 0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetryPolicy(Duration.ofSeconds(2), 2.0, Duration.ofSeconds(1), 0, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(1), -1, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
