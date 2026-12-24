package org.mocken.scheduler;

/**
 * A recurring job. Implementations must make their own mutable configuration
 * thread-safe. The scheduler snapshots cronExpression() during registration;
 * use reschedule(id, newExpression) to publish later changes atomically.
 */
public interface ScheduledJob {
    String id();
    String name();
    String cronExpression();
    void run() throws Exception;
}
