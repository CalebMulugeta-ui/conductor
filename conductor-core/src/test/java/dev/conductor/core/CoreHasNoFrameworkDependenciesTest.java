package dev.conductor.core;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Architectural guard: conductor-core must stay a pure domain module.
 * If someone adds Spring, JDBC drivers or gRPC to core's pom, these classes become loadable and the build fails.
 * Keeping core pure means its logic (the most important logic in the system) is tested in milliseconds
 * without containers, and can't accidentally do I/O.
 */
class CoreHasNoFrameworkDependenciesTest {

    @ParameterizedTest
    @ValueSource(strings = {
            "org.springframework.context.ApplicationContext",
            "org.postgresql.Driver",
            "io.grpc.Channel",
            "com.google.protobuf.Message"
    })
    void frameworkClassIsNotOnCoreClasspath(String className) {
        assertThat(isLoadable(className))
                .as("%s must not be on conductor-core's classpath", className)
                .isFalse();
    }

    private static boolean isLoadable(String className) {
        try {
            Class.forName(className, false, CoreHasNoFrameworkDependenciesTest.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }
}
