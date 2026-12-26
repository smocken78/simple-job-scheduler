package org.mocken.test;

import com.cronutils.model.CronType;
import org.junit.jupiter.api.Test;
import org.mocken.scheduler.AbstractJob;
import org.mocken.scheduler.CronScheduler;

import java.time.ZoneId;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class CronSchedulerStopTest {
	private final CronScheduler scheduler = CronScheduler.getInstance();

	/** Blocks until released or interrupted. */
	private static final class BlockingJob extends AbstractJob<Void> {
		final CountDownLatch started = new CountDownLatch(1);
		final CountDownLatch release = new CountDownLatch(1);
		final CountDownLatch interrupted = new CountDownLatch(1);

		BlockingJob(long id) {
			super(id, "blocking-" + id, "* * * * * ?");
		}

		@Override
		public void run() throws Exception {
			started.countDown();
			try {
				release.await();
			} catch (InterruptedException e) {
				interrupted.countDown();
				throw e;
			}
		}
	}

	private BlockingJob startJob(long id) throws InterruptedException {
		BlockingJob job = new BlockingJob(id);
		scheduler.register(job, CronType.QUARTZ, ZoneId.of("UTC"));
		assertTrue(job.started.await(3, TimeUnit.SECONDS));
		return job;
	}

	@Test
	void stopWithoutTimeoutDoesNotInterrupt() throws Exception {
		BlockingJob job = startJob(101L);
		scheduler.stop(101L);
		assertFalse(job.interrupted.await(500, TimeUnit.MILLISECONDS));
		job.release.countDown();
	}

	@Test
	void stopWithTimeoutInterruptsOnlyAfterTheTimeout() throws Exception {
		BlockingJob job = startJob(102L);
		scheduler.stop(102L, 800);
		assertFalse(job.interrupted.await(300, TimeUnit.MILLISECONDS));
		assertTrue(job.interrupted.await(2, TimeUnit.SECONDS));
	}

	@Test
	void negativeTimeoutIsRejected() {
		assertThrows(IllegalArgumentException.class, () -> scheduler.stop(101L, -1));
	}
}