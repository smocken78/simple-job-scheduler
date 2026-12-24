package org.mocken.scheduler;

public record JobSnapshot(
        Long id,
        String name,
        String cronExpression,
        JobState state,
        boolean registered,
        boolean running,
        long generation) {
}
 