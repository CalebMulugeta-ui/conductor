package dev.conductor.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import dev.conductor.proto.v1.Payload;
import org.junit.jupiter.api.Test;

/** Smoke test: the testkit sees the generated protocol classes it will speak to the engine with. */
class TestkitClasspathTest {

    @Test
    void generatedProtocolClassesAreAvailable() {
        assertThat(Payload.getDefaultInstance().getEncoding()).isEmpty();
    }
}
