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
@org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability
class LedgerIntegrationTest {
    private static final String ALICE = java.util.UUID.randomUUID().toString().replace("-", "").repeat(2);
    private static final String BOB = java.util.UUID.randomUUID().toString().replace("-", "").repeat(2);
    private static final String AUDITOR = java.util.UUID.randomUUID().toString().replace("-", "").repeat(2);

    @org.springframework.test.context.DynamicPropertySource
    static void credentials(org.springframework.test.context.DynamicPropertyRegistry properties) {
        properties.add("paystream.alice.token", () -> ALICE);
        properties.add("paystream.bob.token", () -> BOB);
        properties.add("paystream.auditor.token", () -> AUDITOR);
    }

    @Autowired MockMvc mvc;
    @Autowired TransferService service;
    @Autowired JdbcTemplate db;

    @Autowired EventRelay relay;
    @Autowired ActivityProjection projection;

    @Autowired org.springframework.transaction.support.TransactionTemplate transactions;

    @BeforeEach
    void reset() {
        db.update("DELETE FROM transfer_activity");
        db.update("DELETE FROM transfer_outbox");
        db.update("DELETE FROM journal_entries");
        db.update("DELETE FROM transfers");
        db.update("DELETE FROM accounts WHERE account_id IN ('carol', 'dan')");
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
        mvc.perform(get("/api/v1/accounts/alice/activity").header("Authorization", "Bearer " + ALICE)).andExpect(status().isOk())
                .andExpect(jsonPath("$.transferCount").value(1)).andExpect(jsonPath("$.sentMinor").value(225));
        mvc.perform(get("/api/v1/accounts/bob/activity").header("Authorization", "Bearer " + BOB)).andExpect(jsonPath("$.receivedMinor").value(225));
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
    void operationalMetricsRequireAuditorAndExposeBacklog() throws Exception {
        service.transfer("metric", request(1));
        mvc.perform(get("/actuator/health/readiness")).andExpect(status().isOk());
        mvc.perform(get("/actuator/prometheus").header("Authorization", "Bearer " + ALICE))
                .andExpect(status().isForbidden());
        mvc.perform(get("/actuator/prometheus").header("Authorization", "Bearer " + AUDITOR))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("paystream_outbox_events")));
    }

    @Test
    void missingAndInvalidCredentialsAreRejected() throws Exception {
        mvc.perform(get("/api/v1/accounts/alice/balance")).andExpect(status().isUnauthorized());
        mvc.perform(get("/api/v1/accounts/alice/activity").header("Authorization", "Bearer unknown"))
                .andExpect(status().isUnauthorized());
        mvc.perform(post("/api/v1/transfers")).andExpect(status().isUnauthorized());
    }

    @Test
    void customersReadOnlyTheirOwnAccountAndAuditorsCanReadBoth() throws Exception {
        for (String view : java.util.List.of("balance", "activity")) {
            for (String account : java.util.List.of("alice", "bob")) {
                String path = "/api/v1/accounts/" + account + "/" + view;
                String owner = account.equals("alice") ? ALICE : BOB;
                String stranger = account.equals("alice") ? BOB : ALICE;
                mvc.perform(get(path).header("Authorization", "Bearer " + owner)).andExpect(status().isOk());
                mvc.perform(get(path).header("Authorization", "Bearer " + stranger)).andExpect(status().isForbidden());
                mvc.perform(get(path).header("Authorization", "Bearer " + AUDITOR)).andExpect(status().isOk());
            }
        }
    }

    @Test
    void forbiddenDebitsLeaveNoFinancialOrEventRecords() throws Exception {
        for (String token : java.util.List.of(BOB, AUDITOR)) {
            mvc.perform(post("/api/v1/transfers").header("Authorization", "Bearer " + token)
                    .header("Idempotency-Key", "forbidden").contentType("application/json")
                    .content("{\"source\":\"alice\",\"target\":\"bob\",\"amountMinor\":1250}"))
                    .andExpect(status().isForbidden());
        }
        assertEquals(10000L, service.balance("alice"));
        assertEquals(2500L, service.balance("bob"));
        assertJournal(0);
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM transfers", Integer.class).intValue());
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM transfer_outbox", Integer.class).intValue());
    }

    @Test
    void httpTransferUpdatesBalancesAndJournal() throws Exception {
        mvc.perform(post("/api/v1/transfers").header("Authorization", "Bearer " + ALICE).header("Idempotency-Key", "http-1")
                .contentType("application/json")
                .content("{\"source\":\"alice\",\"target\":\"bob\",\"amountMinor\":1250}"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.transferId").isNotEmpty())
                .andExpect(jsonPath("$.amountMinor").value(1250));
        mvc.perform(get("/api/v1/accounts/alice/balance").header("Authorization", "Bearer " + ALICE)).andExpect(status().isOk())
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
        mvc.perform(post("/api/v1/transfers").header("Authorization", "Bearer " + ALICE).header("Idempotency-Key", "bad")
                .contentType("application/json")
                .content("{\"source\":\"alice\",\"target\":\"bob\",\"amountMinor\":0}"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/accounts/missing/balance").header("Authorization", "Bearer " + AUDITOR)).andExpect(status().isNotFound());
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
    void unrelatedAccountsCanCommitWhileFirstTransferIsOpen() throws Exception {
        db.update("INSERT INTO accounts VALUES ('carol', 500), ('dan', 0)");
        var posted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var held = pool.submit(() -> transactions.executeWithoutResult(status -> {
                service.transfer("held", request(125));
                posted.countDown();
                try {
                    assertTrue(release.await(15, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }));
            try {
                assertTrue(posted.await(5, TimeUnit.SECONDS));
                var other = pool.submit(() -> service.transfer("other",
                        new TransferService.Request("carol", "dan", 200L)));
                assertEquals(200L, other.get(5, TimeUnit.SECONDS).amountMinor());
                assertEquals(300L, service.balance("carol"));
                assertEquals(200L, service.balance("dan"));
            } finally {
                release.countDown();
            }
            held.get(5, TimeUnit.SECONDS);
        }
        assertJournal(4);
    }

    @Test
    void oppositeDirectionsConserveFunds() throws Exception {
        try (var pool = Executors.newFixedThreadPool(6)) {
            var tasks = IntStream.range(0, 40).<Callable<TransferService.Receipt>>mapToObj(i ->
                    () -> service.transfer("pair-" + i, i % 2 == 0 ? request(10)
                            : new TransferService.Request("bob", "alice", 10L))).toList();
            for (var f : pool.invokeAll(tasks, 30, TimeUnit.SECONDS)) f.get();
        }
        assertEquals(10000L, service.balance("alice"));
        assertEquals(2500L, service.balance("bob"));
        assertJournal(80);
    }

    @Test
    void competingAccountPairsCannotShareAKey() throws Exception {
        db.update("INSERT INTO accounts VALUES ('carol', 500), ('dan', 0)");
        var start = new CyclicBarrier(2);
        var requests = java.util.List.of(request(100), new TransferService.Request("carol", "dan", 100L));
        try (var pool = Executors.newFixedThreadPool(2)) {
            var tasks = requests.stream().<Callable<Integer>>map(req -> () -> {
                start.await(5, TimeUnit.SECONDS);
                try {
                    service.transfer("shared", req);
                    return 200;
                } catch (ResponseStatusException ex) {
                    return ex.getStatusCode().value();
                }
            }).toList();
            var results = pool.invokeAll(tasks, 20, TimeUnit.SECONDS);
            assertEquals(java.util.Set.of(200, 409), java.util.Set.of(results.get(0).get(), results.get(1).get()));
        }
        assertEquals(10400L, service.balance("alice") + service.balance("carol"));
        assertEquals(2600L, service.balance("bob") + service.balance("dan"));
        assertJournal(2);
        assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM transfer_outbox", Integer.class).intValue());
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
