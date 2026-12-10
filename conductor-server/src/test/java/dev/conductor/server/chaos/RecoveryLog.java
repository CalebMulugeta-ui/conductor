package dev.conductor.server.chaos;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Records engine recovery times (an M9 input) to the log and to {@code target/recovery-times.csv}. These
 * are raw test-machine measurements, not benchmark claims; M9 measures under controlled load.
 */
final class RecoveryLog {

    private static final Logger log = LoggerFactory.getLogger(RecoveryLog.class);
    private static final Path FILE = Path.of("target", "recovery-times.csv");

    private RecoveryLog() {
    }

    /**
     * @param startup engine launch until its readiness probe is UP
     * @param resumeLag readiness UP until the first new history event for the test's workflows
     */
    static synchronized void record(String scenario, Duration startup, Duration resumeLag) {
        log.info("RECOVERY [{}] engine startup {} ms, ready -> workflows progressing {} ms, total {} ms",
                scenario, startup.toMillis(), resumeLag.toMillis(), startup.plus(resumeLag).toMillis());
        try {
            if (!Files.exists(FILE)) {
                Files.writeString(FILE, "timestamp,scenario,startup_ms,resume_lag_ms,total_ms\n");
            }
            Files.writeString(FILE, Instant.now() + "," + scenario + "," + startup.toMillis() + ","
                    + resumeLag.toMillis() + "," + startup.plus(resumeLag).toMillis() + "\n", StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
