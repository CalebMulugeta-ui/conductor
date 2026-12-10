package dev.conductor.server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Entry point for one Conductor engine node. Nodes are stateless; all coordination goes through Postgres. */
@SpringBootApplication
public class ConductorServerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConductorServerApplication.class, args);
    }
}
