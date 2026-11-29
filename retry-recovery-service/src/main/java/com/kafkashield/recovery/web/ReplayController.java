package com.kafkashield.recovery.web;

import com.kafkashield.recovery.dlt.DltRecord;
import com.kafkashield.recovery.dlt.DltRepository;
import com.kafkashield.recovery.replay.BulkReplayResult;
import com.kafkashield.recovery.replay.ReplayExceptions;
import com.kafkashield.recovery.replay.ReplayResult;
import com.kafkashield.recovery.replay.ReplayService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
public class ReplayController {

    private final ReplayService replay;
    private final DltRepository dlt;

    public ReplayController(ReplayService replay, DltRepository dlt) {
        this.replay = replay;
        this.dlt = dlt;
    }

    @PostMapping("/messages/{eventId}/replay")
    public ResponseEntity<ReplayResult> replayOne(@PathVariable UUID eventId,
                                                  @RequestBody(required = false) @Valid ReplayRequest body,
                                                  Authentication auth, HttpServletRequest req) {
        String reason = body == null ? null : body.reason();
        return ResponseEntity.accepted().body(
                replay.replayEvent(eventId, auth.getName(), role(auth), reason, req.getRemoteAddr()));
    }

    @PostMapping("/messages/dlt/replay/bulk")
    public ResponseEntity<BulkReplayResult> replayBulk(@RequestBody(required = false) @Valid ReplayRequest body,
                                                       Authentication auth, HttpServletRequest req) {
        int limit = body == null || body.limit() == null ? 100 : body.limit();
        String reason = body == null ? null : body.reason();
        return ResponseEntity.accepted().body(
                replay.replayBulk(limit, auth.getName(), role(auth), reason, req.getRemoteAddr()));
    }

    @GetMapping("/dlt")
    public Map<String, Object> list(@RequestParam(defaultValue = "DLT") String status,
                                    @RequestParam(defaultValue = "0") int page,
                                    @RequestParam(defaultValue = "50") int size) {
        int s = Math.max(1, Math.min(size, 200));
        int p = Math.max(0, page);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("content", dlt.listByStatus(status, s, p * s));
        out.put("page", p);
        out.put("size", s);
        out.put("totalElements", dlt.countByStatus(status));
        return out;
    }

    @GetMapping("/dlt/{dltRecordId}")
    public DltRecord get(@PathVariable UUID dltRecordId) {
        return dlt.find(dltRecordId)
                .orElseThrow(() -> new ReplayExceptions.NotFound("DLT record " + dltRecordId + " not found"));
    }

    private static String role(Authentication auth) {
        boolean admin = auth.getAuthorities().stream().anyMatch(a -> a.getAuthority().equals("ROLE_ADMIN"));
        return admin ? "ADMIN" : "OPERATOR";
    }
}
