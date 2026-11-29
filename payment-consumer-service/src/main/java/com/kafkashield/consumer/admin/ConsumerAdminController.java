package com.kafkashield.consumer.admin;

import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/consumer")
public class ConsumerAdminController {

    private final ConsumerControlService control;
    private final LagService lag;

    public ConsumerAdminController(ConsumerControlService control, LagService lag) {
        this.control = control;
        this.lag = lag;
    }

    @PostMapping("/pause")
    public Map<String, Object> pause() {
        control.pauseAll();
        return control.status();
    }

    @PostMapping("/resume")
    public Map<String, Object> resume() {
        control.resumeAll();
        return control.status();
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return control.status();
    }

    @GetMapping("/lag")
    public List<LagService.PartitionLag> lag() {
        return lag.currentLag();
    }
}
