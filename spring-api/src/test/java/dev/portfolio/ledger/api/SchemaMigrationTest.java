package dev.portfolio.ledger.api;

import java.sql.Connection;
import java.util.UUID;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;

import static org.junit.jupiter.api.Assertions.*;

class SchemaMigrationTest {
    // Tests create their own schema; never clean or modify the application schema.
    private final String schema = "migration_" + UUID.randomUUID().toString().replace("-", "");
    private final DriverManagerDataSource data = new DriverManagerDataSource(
            System.getenv().getOrDefault("SPRING_DATASOURCE_URL", "jdbc:h2:mem:" + schema + ";DB_CLOSE_DELAY=-1"),
            System.getenv().getOrDefault("SPRING_DATASOURCE_USERNAME", "sa"),
            System.getenv().getOrDefault("SPRING_DATASOURCE_PASSWORD", ""));

    private final JdbcTemplate db = new JdbcTemplate(data);
    private String table(String name) { return "\"" + schema + "\"." + name; }

    private Flyway flyway() {
        return Flyway.configure().dataSource(data).schemas(schema)
                .baselineOnMigrate(false).cleanDisabled(true).load();
    }

    @Test
    void freshDatabaseMigratesAndRestartDoesNotReseed() {
        var migration = flyway();
        assertEquals(2, migration.migrate().migrationsExecuted);
        migration.validate();
        assertEquals(10000L, db.queryForObject("SELECT balance_minor FROM " + table("accounts")
                + " WHERE account_id='alice'", Long.class));
        db.update("UPDATE " + table("accounts") + " SET balance_minor=9750 WHERE account_id='alice'");
        assertEquals(0, flyway().migrate().migrationsExecuted);
        assertEquals(9750L, db.queryForObject("SELECT balance_minor FROM " + table("accounts")
                + " WHERE account_id='alice'", Long.class));
        assertEquals("2", migration.info().current().getVersion().getVersion());
    }

    @Test
    void explicitLegacyBaselinePreservesExistingTransferAndAddsConstraints() throws Exception {
        db.execute("CREATE SCHEMA \"" + schema + "\"");
        try (Connection connection = data.getConnection()) {
            connection.setSchema(schema);
            ScriptUtils.executeSqlScript(connection,
                    new ClassPathResource("db/migration/V1__initial_ledger.sql"));
        }
        db.update("UPDATE " + table("accounts") + " SET balance_minor=9750 WHERE account_id='alice'");
        db.update("UPDATE " + table("accounts") + " SET balance_minor=2750 WHERE account_id='bob'");
        db.update("INSERT INTO " + table("transfers") + " VALUES ('legacy-key','legacy-id','alice','bob',250)");
        db.update("INSERT INTO " + table("journal_entries") + " VALUES ('legacy-id','alice',-250),('legacy-id','bob',250)");
        db.update("INSERT INTO " + table("transfer_outbox") + " (transfer_id) VALUES ('legacy-id')");

        // Do not silently adopt a populated schema. A verified legacy schema is explicitly baselined at V1.
        assertThrows(FlywayException.class, () -> flyway().migrate());
        flyway().baseline();
        assertEquals(1, flyway().migrate().migrationsExecuted);
        flyway().validate();
        assertEquals(9750L, db.queryForObject("SELECT balance_minor FROM " + table("accounts")
                + " WHERE account_id='alice'", Long.class));
        assertEquals(2, db.queryForObject("SELECT COUNT(*) FROM " + table("journal_entries"), Integer.class));
        assertEquals("legacy-key", db.queryForObject("SELECT request_key FROM " + table("transfers"), String.class));
        assertEquals("PENDING", db.queryForObject("SELECT state FROM " + table("transfer_outbox"), String.class));
        assertThrows(DataIntegrityViolationException.class, () ->
                db.update("UPDATE " + table("transfer_outbox") + " SET failures=-1"));
        assertEquals(0, db.queryForObject("SELECT failures FROM " + table("transfer_outbox"), Integer.class));
    }
}
