package org.mocken.test;

import com.cronutils.model.CronType;
import org.junit.jupiter.api.Test;
import org.mocken.scheduler.AbstractJob;
import org.mocken.scheduler.CronScheduler;

import java.time.ZoneId;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class CronSchedulerRemoveTest {
	private final CronScheduler scheduler = CronScheduler.getInstance();

	private static final class BlockingJob extends AbstractJob<Void> {
		final CountDownLatch started = new CountDownLatch(1);
		final CountDownLatch release = new CountDownLatch(1);
		final CountDownLatch interrupted = new CountDownLatch(1);

		BlockingJob(long id, String cron) {
			super(id, "remove-" + id, cron);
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

	private void register(BlockingJob job) {
		scheduler.register(job, CronType.QUARTZ, ZoneId.of("UTC"));
	}

	@Test
	void idleJobIsGoneAndItsIdIsFree() {
		register(new BlockingJob(201L, "0 0 0 1 1 ?"));
		scheduler.remove(201L);
		assertTrue(scheduler.snapshot(201L).isEmpty());
		assertThrows(IllegalArgumentException.class, () -> scheduler.start(201L));
		assertThrows(IllegalArgumentException.class, () -> scheduler.remove(201L));
		register(new BlockingJob(201L, "0 0 0 1 1 ?"));
		scheduler.remove(201L);
	}

	@Test
	void idOfRunningJobIsFreeOnlyAfterTheRun() throws Exception {
		BlockingJob job = new BlockingJob(202L, "* * * * * ?");
		register(job);
		assertTrue(job.started.await(3, TimeUnit.SECONDS));
		scheduler.remove(202L);
		assertTrue(scheduler.snapshot(202L).isEmpty());
		assertTrue(scheduler.jobs().stream().noneMatch(s -> s.id() == 202L));
		assertThrows(IllegalStateException.class, () -> register(new BlockingJob(202L, "0 0 0 1 1 ?")));
		assertFalse(job.interrupted.await(300, TimeUnit.MILLISECONDS));
		job.release.countDown();

		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
		while (true) {
			try {
				register(new BlockingJob(202L, "0 0 0 1 1 ?"));
				break;
			} catch (IllegalStateException stillRunning) {
				assertTrue(System.nanoTime() < deadline);
				Thread.sleep(10);
			}
		}
		scheduler.remove(202L);
	}

	@Test
	void removeWithTimeoutInterruptsTheRun() throws Exception {
		BlockingJob job = new BlockingJob(203L, "* * * * * ?");
		register(job);
		assertTrue(job.started.await(3, TimeUnit.SECONDS));
		scheduler.remove(203L, 300);
		assertTrue(job.interrupted.await(2, TimeUnit.SECONDS));
		assertTrue(scheduler.snapshot(203L).isEmpty());
	}
}