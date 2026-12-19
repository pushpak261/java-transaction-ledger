package dev.portfolio.ledger.api;

import org.springframework.web.bind.annotation.*;
import org.springframework.security.access.prepost.PreAuthorize;

@RestController
@RequestMapping("/api/v1")
public class LedgerController {
    private final TransferService service;

    public LedgerController(TransferService service) {
        this.service = service;
    }

    @PreAuthorize("hasRole('CUSTOMER') and #p1.source() == authentication.name")
    @PostMapping("/transfers")
    public TransferService.Receipt transfer(@RequestHeader("Idempotency-Key") String key,
                                            @RequestBody TransferService.Request request) {
        return service.transfer(key, request);
    }

    public record Balance(String accountId, long balanceMinor) {}

    @PreAuthorize("hasRole('AUDITOR') or #p0 == authentication.name")
    @GetMapping("/accounts/{id}/balance")
    public Balance balance(@PathVariable("id") String id) {
        return new Balance(id, service.balance(id));
    }
}
