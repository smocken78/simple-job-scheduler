package org.mocken.test;

import com.cronutils.model.CronType;
import org.junit.jupiter.api.Test;
import org.mocken.scheduler.AbstractJob;
import org.mocken.scheduler.CronScheduler;

import java.time.Duration;
import java.time.ZoneId;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** close() ends the singleton for good, so this class needs its own JVM. */
class CronSchedulerCloseTest {

    @Test
    void closeWaitsForRunningJobsWithoutInterruptingThem() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);

        class WaitingJob extends AbstractJob<Void> {
            WaitingJob() {
                super(1L, "wait", "*/1 * * * * ?");
            }

            @Override
            public void run() throws Exception {
                started.countDown();
                finish.await();
                finished.countDown();
            }
        }

        CronScheduler scheduler = CronScheduler.getInstance();
        scheduler.register(new WaitingJob(), CronType.QUARTZ, ZoneId.of("UTC"));
        assertTrue(started.await(3, TimeUnit.SECONDS));

        Thread closer = Thread.ofPlatform().start(scheduler::close);
        closer.join(200);
        assertTrue(closer.isAlive());
        finish.countDown();

        closer.join(Duration.ofSeconds(3).toMillis());
        assertFalse(closer.isAlive());
        assertEquals(0L, finished.getCount());
        assertThrows(IllegalStateException.class,
                () -> scheduler.register(new WaitingJob(), CronType.QUARTZ, ZoneId.of("UTC")));
    }
}