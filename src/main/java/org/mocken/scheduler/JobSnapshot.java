package org.mocken.scheduler;

import java.time.Instant;

public record JobSnapshot(
        Long id,
        String name,
        String cronExpression,
        JobState state,
        boolean running,
        Instant nextExecution) {
}
 