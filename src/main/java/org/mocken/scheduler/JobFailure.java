package org.mocken.scheduler;

import java.time.Instant;

public record JobFailure(Long jobId, String jobName, Instant occurredAt, Throwable cause) {
}
 