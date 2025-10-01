package me.sathish;

public enum SagaStatus {
    INITIATED,      // Transaction received, log started
    RUNNING,        // Steps are being executed
    COMPENSATING,   // Compensation is running
    COMPLETED,      // All forward steps succeeded
    ROLLED_BACK,    // All compensation steps succeeded
    CRITICAL_FAILURE //
}
