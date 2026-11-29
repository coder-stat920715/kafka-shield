package com.kafkashield.consumer.processing;

import com.kafkashield.common.events.PaymentEventV1;
import com.kafkashield.common.exceptions.PermanentProcessingException;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class LedgerRepository {

    private record Account(String currency, BigDecimal balance) {
    }

    private final JdbcTemplate jdbc;

    public LedgerRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Debits the payer and credits the payee. Both accounts are locked in a fixed (sorted) order so concurrent
     * payments between the same accounts cannot deadlock. Must run inside the caller's transaction.
     */
    public void apply(PaymentEventV1 e, BigDecimal initialBalance) {
        String payer = e.payerAccountId();
        String payee = e.payeeAccountId();
        String first = payer.compareTo(payee) <= 0 ? payer : payee;
        String second = first.equals(payer) ? payee : payer;

        for (String id : new String[] {first, second}) {
            jdbc.update("INSERT INTO account(account_id, currency, balance) VALUES (?, ?, ?) "
                    + "ON CONFLICT (account_id) DO NOTHING", id, e.currency(), initialBalance);
        }
        Map<String, Account> locked = new HashMap<>();
        jdbc.query("SELECT account_id, currency, balance FROM account WHERE account_id IN (?, ?) "
                        + "ORDER BY account_id FOR UPDATE",
                rs -> {
                    locked.put(rs.getString("account_id"),
                            new Account(rs.getString("currency").trim(), rs.getBigDecimal("balance")));
                }, first, second);

        for (String id : new String[] {payer, payee}) {
            if (!locked.get(id).currency().equals(e.currency())) {
                throw new PermanentProcessingException("CURRENCY_MISMATCH",
                        "Account " + id + " is held in " + locked.get(id).currency());
            }
        }
        if (locked.get(payer).balance().compareTo(e.amount()) < 0) {
            throw new PermanentProcessingException("INSUFFICIENT_FUNDS", "Insufficient funds on account " + payer);
        }
        jdbc.update("UPDATE account SET balance = balance - ?, version = version + 1, updated_at = now() "
                + "WHERE account_id = ?", e.amount(), payer);
        jdbc.update("UPDATE account SET balance = balance + ?, version = version + 1, updated_at = now() "
                + "WHERE account_id = ?", e.amount(), payee);

        String ledgerSql = "INSERT INTO payment_ledger(event_id, payment_id, account_id, entry_type, amount, currency) "
                + "VALUES (?, ?, ?, ?, ?, ?)";
        jdbc.update(ledgerSql, e.eventId(), e.paymentId(), payer, "DEBIT", e.amount(), e.currency());
        jdbc.update(ledgerSql, e.eventId(), e.paymentId(), payee, "CREDIT", e.amount(), e.currency());
    }
}
