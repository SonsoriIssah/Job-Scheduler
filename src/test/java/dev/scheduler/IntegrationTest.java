package dev.scheduler;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Base class for tests against real PostgreSQL. Every subclass shares one Spring context and
 * one container; tables are emptied before each test.
 */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "scheduler.api-key=" + IntegrationTest.API_KEY)
public abstract class IntegrationTest {

    public static final String API_KEY = "test-api-key";

    @Autowired
    protected JdbcClient jdbc;

    @BeforeEach
    void cleanDatabase() {
        jdbc.sql("TRUNCATE effects, job_attempts, jobs").update();
    }
}
