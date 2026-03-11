package com.company.notification.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Event representing a new user registration.
 * Consumed from the "users.user.registered" stream.
 *
 * No changes needed for MyKafka migration - this is a plain POJO.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserRegisteredEvent {

    private String userId;
    private String email;
    private String firstName;
    private String lastName;
    private String locale;
    private Instant registeredAt;
    private String correlationId;
}
