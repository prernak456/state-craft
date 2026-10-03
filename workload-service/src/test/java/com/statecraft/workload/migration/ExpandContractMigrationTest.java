package com.statecraft.workload.migration;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Proves the expand/contract split actually gates the schema change: running only expand/ leaves
 * both the old and new columns in place (safe for an old app instance still running), and the
 * dropped column only disappears once contract/ is explicitly included — against a real Postgres,
 * not a mock.
 */
@Testcontainers
class ExpandContractMigrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"));

    @Test
    void contractPhaseOnlyDropsTheOldColumnOnceApplied() throws Exception {
        Flyway.configure()
                .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration/expand")
                .load()
                .migrate();

        assertThat(columnExists("name")).isTrue();
        assertThat(columnExists("display_name")).isTrue();

        Flyway.configure()
                .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration/expand", "classpath:db/migration/contract")
                .load()
                .migrate();

        assertThat(columnExists("name")).isFalse();
        assertThat(columnExists("display_name")).isTrue();
    }

    private boolean columnExists(String columnName) throws Exception {
        String sql = "SELECT column_name FROM information_schema.columns WHERE table_name = 'item' AND column_name = ?";
        try (Connection connection =
                     DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             var statement = connection.prepareStatement(sql)) {
            statement.setString(1, columnName);
            try (ResultSet resultSet = statement.executeQuery()) {
                return resultSet.next();
            }
        }
    }
}
