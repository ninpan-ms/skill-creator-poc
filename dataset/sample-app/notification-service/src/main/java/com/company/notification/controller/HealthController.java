package com.company.notification.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;

/**
 * Minimal health endpoint for liveness and readiness probes.
 *
 * <p>Kubernetes (or any orchestrator) hits {@code GET /health} to determine
 * whether this instance should receive traffic. In a production setup this
 * would be replaced by Spring Boot Actuator, but we keep it simple here
 * to avoid additional dependencies.
 */
@RestController
public class HealthController {

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "UP",
                "service", "notification-service",
                "timestamp", Instant.now().toString()
        ));
    }
}
