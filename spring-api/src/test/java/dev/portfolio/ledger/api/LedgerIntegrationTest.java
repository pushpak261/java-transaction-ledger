package dev.portfolio.ledger.api;

import java.util.concurrent.*;
import java.util.stream.IntStream;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = "ledger.worker=false")
@AutoConfigureMockMvc
class LedgerIntegrationTest {
    @Autowired MockMvc mvc;
    @Autowired TransferService service;
    @Autowired JdbcTemplate db;

    @Autowired EventRelay relay;
    @Autowired ActivityProjection projection;

    @BeforeEach
    void reset() {
        db.update("DELETE FROM transfer_activity");
        db.update("DELETE FROM transfer_outbox");
        db.update("DELETE FROM journal_entries");
        db.update("DELETE FROM transfers");
        db.update("UPDATE accounts SET balance_minor = 10000 WHERE account_id = 'alice'");
        db.update("UPDATE accounts SET balance_minor = 2500 WHERE account_id = 'bob'");
    }

    private TransferService.Request request(long amount) {
        return new TransferService.Request("alice", "bob", amount);
    }

    private void assertJournal(int count) {
        assertEquals(count, db.queryForObject("SELECT COUNT(*) FROM journal_entries", Integer.class).intValue());
        assertEquals(0L, db.queryForObject("SELECT COALESCE(SUM(delta_minor),0) FROM journal_entries", Long.class).longValue());
    }

    @Test
    void rejectedCreditRollsBackBothBalancesReceiptAndDebit() {
        // Reject only the final insert, after both balance updates and the debit.
        db.execute("ALTER TABLE journal_entries ADD CONSTRAINT reject_test_credit CHECK (delta_minor <> 375)");
        try {
            assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                    () -> service.transfer("retry-after-rollback", request(375)));
            assertEquals(10000L, service.balance("alice"));
            assertEquals(2500L, service.balance("bob"));
            assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM transfers", Integer.class).intValue());
            assertJournal(0);
        } finally {
            db.execute("ALTER TABLE journal_entries DROP CONSTRAINT reject_test_credit");
        }

        var receipt = service.transfer("retry-after-rollback", request(375));
        assertEquals(receipt, service.transfer("retry-after-rollback", request(375)));
        assertEquals(9625L, service.balance("alice"));
        assertEquals(2875L, service.balance("bob"));
        assertJournal(2);
    }

    @Test
    void outboxFailureRollsBackPostedTransfer() {
        db.execute("ALTER TABLE transfer_outbox ADD CONSTRAINT block_event CHECK (state <> 'PENDING')");
        try {
            assertThrows(org.springframework.dao.DataIntegrityViolationException.class,
                    () -> service.transfer("blocked", request(200)));
            assertEquals(10000L, service.balance("alice"));
            assertEquals(2500L, service.balance("bob"));
            assertJournal(0);
            assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM transfers", Integer.class).intValue());
        } finally {
            db.execute("ALTER TABLE transfer_outbox DROP CONSTRAINT block_event");
        }
    }

    @Test
    void lostAcknowledgementDoesNotDoubleCountActivity() throws Exception {
        var receipt = service.transfer("lost", request(225));
        assertEquals(receipt, service.transfer("lost", request(225)));
        assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM transfer_outbox", Integer.class).intValue());
        relay.drain(0, id -> {
            projection.accept(id);
            throw new IllegalStateException("Lost ack");
        });
        relay.drain(999, id -> fail("Retried too early"));
        relay.drain(1000, projection::accept);
        assertEquals("SENT", db.queryForObject("SELECT state FROM transfer_outbox", String.class));
        mvc.perform(get("/api/v1/accounts/alice/activity")).andExpect(status().isOk())
                .andExpect(jsonPath("$.transferCount").value(1)).andExpect(jsonPath("$.sentMinor").value(225));
        mvc.perform(get("/api/v1/accounts/bob/activity")).andExpect(jsonPath("$.receivedMinor").value(225));
        assertJournal(2);
    }

    @Test
    void repeatedFailureParksEventWithoutReversingTransfer() {
        service.transfer("offline", request(100));
        for (long now : new long[]{0, 1000, 3000, 7000, 15000}) {
            relay.drain(now, id -> { throw new IllegalStateException("Broker offline"); });
        }
        relay.drain(60000, id -> fail("Dead event should stay parked"));
        assertEquals("DEAD", db.queryForObject("SELECT state FROM transfer_outbox", String.class));
        assertEquals(9900L, service.balance("alice"));
        assertJournal(2);
    }

    @Test
    void httpTransferUpdatesBalancesAndJournal() throws Exception {
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "http-1")
                .contentType("application/json")
                .content("{\"source\":\"alice\",\"target\":\"bob\",\"amountMinor\":1250}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.transferId").isNotEmpty())
                .andExpect(jsonPath("$.amountMinor").value(1250));
        mvc.perform(get("/api/v1/accounts/alice/balance")).andExpect(status().isOk())
                .andExpect(jsonPath("$.balanceMinor").value(8750));
        assertEquals(3750L, service.balance("bob"));
        assertJournal(2);
    }

    @Test
    void identicalReplayReturnsSameReceipt() {
        assertEquals(service.transfer("replay", request(500)), service.transfer("replay", request(500)));
        assertEquals(9500L, service.balance("alice"));
        assertJournal(2);
    }

    @Test
    void changedReplayIsConflict() {
        service.transfer("replay", request(500));
        var ex = assertThrows(ResponseStatusException.class, () -> service.transfer("replay", request(501)));
        assertEquals(409, ex.getStatusCode().value());
        assertJournal(2);
    }

    @Test
    void insufficientFundsLeavesNoWritesAndKeyCanBeRetried() {
        assertThrows(ResponseStatusException.class, () -> service.transfer("retry", request(15000)));
        assertEquals(10000L, service.balance("alice"));
        assertJournal(0);
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM transfers", Integer.class).intValue());
        service.transfer("retry", request(100));
        assertJournal(2);
    }

    @Test
    void rejectsInvalidAndUnknownAccount() throws Exception {
        mvc.perform(post("/api/v1/transfers").header("Idempotency-Key", "bad")
                .contentType("application/json")
                .content("{\"source\":\"alice\",\"target\":\"bob\",\"amountMinor\":0}"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/accounts/missing/balance")).andExpect(status().isNotFound());
        assertJournal(0);
    }

    @Test
    void overflowLeavesNoWrites() {
        db.update("UPDATE accounts SET balance_minor = ? WHERE account_id = 'bob'", Long.MAX_VALUE);
        assertThrows(ResponseStatusException.class, () -> service.transfer("overflow", request(1)));
        assertEquals(10000L, service.balance("alice"));
        assertJournal(0);
    }

    @Test
    void concurrentIdenticalRequestsApplyOnce() throws Exception {
        try (var executor = Executors.newFixedThreadPool(8)) {
            var tasks = IntStream.range(0, 24)
                    .<Callable<TransferService.Receipt>>mapToObj(i -> () -> service.transfer("same", request(300)))
                    .toList();
            var futures = executor.invokeAll(tasks, 30, TimeUnit.SECONDS);
            var first = futures.getFirst().get();
            for (var future : futures) assertEquals(first, future.get());
        }
        assertEquals(9700L, service.balance("alice"));
        assertJournal(2);
    }

    @Test
    void concurrentWithdrawalsCannotOverspend() throws Exception {
        try (var executor = Executors.newFixedThreadPool(8)) {
            var tasks = IntStream.range(0, 20).<Callable<Boolean>>mapToObj(i -> () -> {
                try {
                    service.transfer("key-" + i, request(1000));
                    return true;
                } catch (ResponseStatusException ex) {
                    assertEquals(409, ex.getStatusCode().value());
                    return false;
                }
            }).toList();
            int successful = 0;
            for (var future : executor.invokeAll(tasks, 30, TimeUnit.SECONDS)) {
                if (future.get()) successful++;
            }
            assertEquals(10, successful);
        }
        assertEquals(0L, service.balance("alice"));
        assertEquals(12500L, service.balance("bob"));
        assertJournal(20);
    }
}
