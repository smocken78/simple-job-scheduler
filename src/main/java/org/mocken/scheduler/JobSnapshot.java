package org.mocken.scheduler;

import java.time.Instant;

/**
 * State of a job at the time of the query.
 *
 * @param nextExecution next planned start, also while the job is running;
 *                      null if the job is stopped or there is no further occurrence
 * @param lastExecution time the latest run was triggered, including a current
 *                      one; null if the job has not run since it was registered
 */
public record JobSnapshot(
        Long id,
        String name,
        String cronExpression,
        JobState state,
        boolean running,
        Instant nextExecution,
        Instant lastExecution) {
}