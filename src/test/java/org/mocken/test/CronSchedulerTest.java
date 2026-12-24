package org.mocken.test;

import com.cronutils.model.CronType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mocken.scheduler.AbstractJob;
import org.mocken.scheduler.CronScheduler;
import org.mocken.scheduler.JobSnapshot;
import org.mocken.scheduler.JobState;

import java.time.ZoneId;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

class CronSchedulerTest {
    private static final ZoneId UTC = ZoneId.of("UTC");
    private static final String EVERY_SECOND = "*/1 * * * * ?"; // Quartz

    // One scheduler for the whole JVM: every test uses its own job ids.
    private final CronScheduler scheduler = CronScheduler.getInstance();

    @AfterEach
    void stopAllJobs() {
        scheduler.jobs().forEach(job -> scheduler.stop(job.id()));
    }

    @Test
    void getInstanceReturnsTheSameScheduler() {
        assertSame(scheduler, CronScheduler.getInstance());
    }

    @Test
    void listsJobsAndStartsAndStopsThem() throws Exception {
        CountDownLatch ran = new CountDownLatch(1);
        scheduler.register(job(21L, "b", "0 0 0 1 1 ?", () -> {}), CronType.QUARTZ, UTC);
        scheduler.register(job(20L, "a", EVERY_SECOND, ran::countDown), CronType.QUARTZ, UTC);
        assertEquals(java.util.List.of(20L, 21L), scheduler.jobs().stream()
                .map(JobSnapshot::id)
                .filter(id -> id == 20L || id == 21L)
                .toList());

        scheduler.stop(20L);
        assertEquals(JobState.STOPPED, scheduler.snapshot(20L).orElseThrow().state());
        assertNull(scheduler.snapshot(20L).orElseThrow().nextExecution());

        scheduler.start(20L);
        assertTrue(ran.await(3, TimeUnit.SECONDS));
        assertNotEquals(JobState.STOPPED, scheduler.snapshot(20L).orElseThrow().state());
    }

    @Test
    void duplicateAndUnknownIdsAreRejected() {
        scheduler.register(job(22L, "x", EVERY_SECOND, () -> {}), CronType.QUARTZ, UTC);
        assertThrows(IllegalArgumentException.class, () -> scheduler.register(
                job(22L, "y", EVERY_SECOND, () -> {}), CronType.QUARTZ, UTC));
        assertThrows(IllegalArgumentException.class, () -> scheduler.stop(99L));
    }

    @Test
    void failingJobIsLoggedAndKeepsRunning() throws Exception {
        CountDownLatch logged = new CountDownLatch(2);
        Logger logger = Logger.getLogger(CronScheduler.class.getName());
        Handler handler = new Handler() {
            @Override public void publish(LogRecord record) {
                if (record.getMessage().startsWith("Job 12 ")) {
                    logged.countDown();
                }
            }
            @Override public void flush() {}
            @Override public void close() {}
        };
        logger.addHandler(handler);
        try {
            scheduler.register(job(12L, "boom", EVERY_SECOND, () -> {
                throw new IllegalStateException("boom");
            }), CronType.QUARTZ, UTC);
            assertTrue(logged.await(4, TimeUnit.SECONDS));
        } finally {
            logger.removeHandler(handler);
        }
    }

    @Test
    void jobDoesNotOverlapWithItself() throws Exception {
        AtomicInteger running = new AtomicInteger();
        AtomicInteger max = new AtomicInteger();
        CountDownLatch twoRuns = new CountDownLatch(2);
        scheduler.register(job(13L, "slow", EVERY_SECOND, () -> {
            max.accumulateAndGet(running.incrementAndGet(), Math::max);
            Thread.sleep(1500);
            running.decrementAndGet();
            twoRuns.countDown();
        }), CronType.QUARTZ, UTC);

        assertTrue(twoRuns.await(8, TimeUnit.SECONDS));
        assertEquals(1, max.get());
    }

    @Test
    void dispatchesRecurringJobOnVirtualThread() throws Exception {
        CountDownLatch ran = new CountDownLatch(1);
        scheduler.register(job(1L, "a", EVERY_SECOND, () -> {
            assertTrue(Thread.currentThread().isVirtual());
            ran.countDown();
        }), CronType.QUARTZ, UTC);

        assertTrue(ran.await(3, TimeUnit.SECONDS));
    }

    @Test
    void rescheduleWhileRunningTakesEffectAfterCurrentRun() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch allowFirstToFinish = new CountDownLatch(1);
        CountDownLatch secondRun = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();

        TestJob job = job(2L, "after", EVERY_SECOND, () -> {
            int n = calls.incrementAndGet();
            if (n == 1) {
                firstStarted.countDown();
                allowFirstToFinish.await();
            } else {
                secondRun.countDown();
            }
        });

        try {
            scheduler.register(job, CronType.QUARTZ, UTC);
            assertTrue(firstStarted.await(3, TimeUnit.SECONDS));

            // A valid new Quartz expression; it is recorded, not dispatched in parallel.
            scheduler.reschedule(2L, "0/2 * * * * ?");
            assertEquals(1, calls.get());

            allowFirstToFinish.countDown();
            assertTrue(secondRun.await(4, TimeUnit.SECONDS));
            assertEquals("0/2 * * * * ?",
                    scheduler.snapshot(2L).orElseThrow().cronExpression());
        } finally {
            allowFirstToFinish.countDown();
            }
    }

    @Test
    void stopLetsTheCurrentRunFinishAndPreventsFurtherRuns() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();

        scheduler.register(job(3L, "stop", EVERY_SECOND, () -> {
            calls.incrementAndGet();
            started.countDown();
            finish.await();
            finished.countDown();
        }), CronType.QUARTZ, UTC);

        assertTrue(started.await(3, TimeUnit.SECONDS));
        scheduler.stop(3L);
        assertTrue(scheduler.snapshot(3L).orElseThrow().running());
        finish.countDown();
        assertTrue(finished.await(2, TimeUnit.SECONDS));
        Thread.sleep(2100);
        assertEquals(1, calls.get());
    }

    @Test
    void invalidRescheduleDoesNotCorruptCurrentSchedule() throws Exception {
        CountDownLatch ran = new CountDownLatch(1);
        scheduler.register(job(5L, "valid", EVERY_SECOND, ran::countDown),
                CronType.QUARTZ, UTC);
        assertThrows(RuntimeException.class,
                () -> scheduler.reschedule(5L, "not a cron"));
        assertTrue(ran.await(3, TimeUnit.SECONDS));
    }

    @Test
    void supportsDifferentCronDialectsPerRegistration() {
        scheduler.register(job(6L, "unix", "*/5 * * * *", () -> {}),
                CronType.UNIX, UTC);
        scheduler.register(job(7L, "quartz", "0/5 * * * * ?", () -> {}),
                CronType.QUARTZ, UTC);
        scheduler.register(job(8L, "spring", "*/5 * * * * *", () -> {}),
                CronType.SPRING, UTC);
        assertTrue(scheduler.jobs().stream().map(JobSnapshot::id).toList()
                    .containsAll(java.util.List.of(6L, 7L, 8L)));
    }

    @Test
    void closeFromOwnJobIsRejectedRatherThanDeadlocking() throws Exception {
        CountDownLatch rejected = new CountDownLatch(1);
        scheduler.register(job(9L, "self", EVERY_SECOND, () -> {
            assertThrows(IllegalStateException.class, scheduler::close);
            rejected.countDown();
        }), CronType.QUARTZ, UTC);

        assertTrue(rejected.await(3, TimeUnit.SECONDS));
    }

    @Test
    void jobRejectsNullAndReadsItsObject() throws Exception {
        assertThrows(NullPointerException.class, () -> job(null, "n", EVERY_SECOND, () -> {}));
        assertThrows(NullPointerException.class, () -> job(10L, null, EVERY_SECOND, () -> {}));
        assertThrows(NullPointerException.class, () -> job(10L, "n", null, () -> {}));

        RecordingJob recording = new RecordingJob(11L, "first");
        scheduler.register(recording, CronType.QUARTZ, UTC);
        assertEquals("first", recording.seen.poll(3, TimeUnit.SECONDS));
        recording.setObject("second");
        recording.seen.clear();
        assertEquals("second", recording.seen.poll(3, TimeUnit.SECONDS));
    }

    private static TestJob job(Long id, String name, String expression, Action action) {
        return new TestJob(id, name, expression, action);
    }

    /** A real job class; its object is the action to execute. */
    private static final class TestJob extends AbstractJob<Action> {
        TestJob(Long id, String name, String expression, Action action) {
            super(id, name, expression, action);
        }

        @Override
        public void run() throws Exception {
            getObject().run();
        }
    }

    private static final class RecordingJob extends AbstractJob<String> {
        final LinkedBlockingQueue<String> seen = new LinkedBlockingQueue<>();

        RecordingJob(Long id, String object) {
            super(id, "recording", EVERY_SECOND, object);
        }

        @Override
        public void run() {
            seen.add(getObject());
        }
    }

    @FunctionalInterface
    private interface Action {
        void run() throws Exception;
    }
}