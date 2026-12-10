package dev.conductor.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class ActivityOptionsTest {

    @Test
    void defaultsHaveAStartToCloseTimeoutAndTheDefaultRetryPolicy() {
        ActivityOptions defaults = ActivityOptions.defaults();

        assertThat(defaults.startToCloseTimeout()).isEqualTo(Duration.ofSeconds(60));
        assertThat(defaults.heartbeatTimeout()).isNull();
        assertThat(defaults.scheduleToCloseTimeout()).isNull();
        assertThat(defaults.retryPolicy()).isEqualTo(RetryPolicy.DEFAULT);
    }

    @Test
    void nullRetryPolicyMeansDefault() {
        ActivityOptions options = new ActivityOptions(Duration.ofSeconds(5), null, null, null);

        assertThat(options.retryPolicy()).isEqualTo(RetryPolicy.DEFAULT);
    }

    @Test
    void attemptLeaseIsTheShorterOfStartToCloseAndHeartbeat() {
        assertThat(new ActivityOptions(Duration.ofSeconds(30), null, null, null).initialLease())
                .isEqualTo(Duration.ofSeconds(30));
        assertThat(new ActivityOptions(Duration.ofSeconds(30), Duration.ofSeconds(5), null, null).initialLease())
                .isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void timeoutsMustBePositive() {
        assertThatThrownBy(() -> new ActivityOptions(null, null, null, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ActivityOptions(Duration.ZERO, null, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ActivityOptions(Duration.ofSeconds(1), Duration.ofSeconds(-1), null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ActivityOptions(Duration.ofSeconds(1), null, Duration.ZERO, null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
