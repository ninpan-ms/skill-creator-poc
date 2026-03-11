package com.company.notification.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Domain event emitted by the user-service when a new user completes
 * registration. The notification service reacts by sending a welcome
 * email/SMS to the newly registered user.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class UserRegisteredEvent {

    /** Unique identifier of the newly registered user. */
    private String userId;

    /** Primary email address — used as the delivery target for email notifications. */
    private String email;

    /** Display name chosen during registration. */
    private String username;

    /** Timestamp of successful registration (UTC). */
    private Instant registeredAt;

    /**
     * User's preferred locale (e.g. "en-US", "de-DE").
     * Determines which notification template variant to use.
     */
    private String locale;
}
