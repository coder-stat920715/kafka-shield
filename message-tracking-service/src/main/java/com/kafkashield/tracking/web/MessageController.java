package com.kafkashield.tracking.web;

import com.kafkashield.tracking.query.HistoryEntry;
import com.kafkashield.tracking.query.LagService;
import com.kafkashield.tracking.query.MessageQueryRepository;
import com.kafkashield.tracking.query.MessageView;
import com.kafkashield.tracking.query.PageResponse;
import com.kafkashield.tracking.query.SearchCriteria;
import com.kafkashield.tracking.query.SortSpec;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/messages")
public class MessageController {

    private static final Set<String> STATUSES =
            Set.of("RECEIVED", "PROCESSING", "SUCCESS", "FAILED", "RETRY_PENDING", "DLT", "REPLAYED");
    private static final List<String> FAILED = List.of("FAILED", "RETRY_PENDING", "DLT");

    private final MessageQueryRepository repository;
    private final LagService lagService;

    public MessageController(MessageQueryRepository repository, LagService lagService) {
        this.repository = repository;
        this.lagService = lagService;
    }

    @GetMapping("/{eventId}")
    public MessageView get(@PathVariable UUID eventId) {
        return repository.findById(eventId).orElseThrow(() -> new MessageNotFoundException(eventId));
    }

    @GetMapping("/{eventId}/history")
    public List<HistoryEntry> history(@PathVariable UUID eventId) {
        if (repository.findById(eventId).isEmpty()) {
            throw new MessageNotFoundException(eventId);
        }
        return repository.history(eventId);
    }

    @GetMapping("/search")
    public PageResponse<MessageView> search(
            @RequestParam(required = false) UUID paymentId,
            @RequestParam(required = false) String correlationId,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String topic,
            @RequestParam(required = false) Instant from,
            @RequestParam(required = false) Instant to,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestParam(required = false) String sort) {
        if (status != null) {
            requireStatus(status);
        }
        return repository.search(new SearchCriteria(paymentId, correlationId, status, topic, from, to), null,
                page(page), size(size), SortSpec.parse(sort));
    }

    @GetMapping("/status/{status}")
    public PageResponse<MessageView> byStatus(@PathVariable String status,
                                              @RequestParam(defaultValue = "0") int page,
                                              @RequestParam(defaultValue = "20") int size,
                                              @RequestParam(required = false) String sort) {
        requireStatus(status);
        return repository.search(new SearchCriteria(null, null, status, null, null, null), null, page(page), size(size),
                SortSpec.parse(sort));
    }

    @GetMapping("/failed")
    public PageResponse<MessageView> failed(@RequestParam(defaultValue = "0") int page,
                                            @RequestParam(defaultValue = "20") int size,
                                            @RequestParam(required = false) String sort) {
        return repository.search(new SearchCriteria(null, null, null, null, null, null), FAILED, page(page), size(size),
                SortSpec.parse(sort));
    }

    @GetMapping("/dlt")
    public PageResponse<MessageView> dlt(@RequestParam(defaultValue = "0") int page,
                                         @RequestParam(defaultValue = "20") int size,
                                         @RequestParam(required = false) String sort) {
        return repository.search(new SearchCriteria(null, null, "DLT", null, null, null), null, page(page), size(size),
                SortSpec.parse(sort));
    }

    @GetMapping("/lag")
    public List<LagService.PartitionLag> lag() {
        return lagService.lag();
    }

    @GetMapping("/statistics")
    public Map<String, Object> statistics() {
        return repository.statistics();
    }

    private static void requireStatus(String status) {
        if (!STATUSES.contains(status)) {
            throw new IllegalArgumentException("Unknown status '" + status + "'. Allowed: " + STATUSES);
        }
    }

    private static int page(int page) {
        return Math.max(0, page);
    }

    private static int size(int size) {
        return Math.max(1, Math.min(size, 200));
    }
}
