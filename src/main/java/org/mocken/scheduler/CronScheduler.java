package org.mocken.scheduler;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
 
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
 
/**
 * In-memory cron scheduler: one timer thread, one virtual thread per run.
 * Application code uses the single instance from {@link #getInstance()}; the
 * package-private constructors exist for tests. close() is final for an
 * instance, so call it on the singleton only when the application stops.
 *
 * <ul>
 *   <li>All mutable state is guarded by {@code lock}. User code and the failure
 *       handler are never invoked while it is held.</li>
 *   <li>A job never overlaps with itself. Occurrences that fall into a running
 *       execution are skipped. After a pause (suspend, long GC) a due job runs
 *       once; missed occurrences are not replayed.</li>
 *   <li>reschedule: takes effect immediately, or after the current run.</li>
 *   <li>unregister: interrupts the current run. Registering the same id again
 *       before that run has ended can overlap with it.</li>
 *   <li>close: waits for running jobs, does not interrupt them.</li>
 *   <li>A job whose expression has no further occurrence is removed.</li>
 *   <li>DST follows cron-utils: a time inside the spring gap may be skipped.</li>
 * </ul>
 */
public final class CronScheduler implements AutoCloseable {
    /** Upper bound for one sleep, so that wall clock changes are noticed. */
    private static final Duration MAX_SLEEP = Duration.ofSeconds(10);
 
    private final Object lock = new Object();
    private final Map<Long, Entry> entries = new HashMap<>();          // guarded by lock
    private boolean closed;                                              // guarded by lock
    private final AtomicInteger activeJobs = new AtomicInteger();
 
    private final Map<CronType, CronParser> parsers = new ConcurrentHashMap<>();
    private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(
            1, Thread.ofPlatform().name("cron-timer").daemon(false).factory());
    private final ExecutorService workers = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("cron-job-", 0).factory());
    private final ThreadLocal<Boolean> insideJob = new ThreadLocal<>();
    private volatile Consumer<JobFailure> failureHandler;
 
    private static final class Holder { // created lazily and thread-safe by the JVM
        static final CronScheduler INSTANCE = new CronScheduler();
    }
 
    public static CronScheduler getInstance() {
        return Holder.INSTANCE;
    }
 
    CronScheduler() {
        this(failure -> {
            System.err.println("Scheduled job failed: " + failure.jobId()
                    + " (" + failure.jobName() + ")");
            failure.cause().printStackTrace(System.err);
        });
    }
 
    CronScheduler(Consumer<JobFailure> failureHandler) {
        setFailureHandler(failureHandler);
        timer.setRemoveOnCancelPolicy(true); // cancelled triggers must not pile up
    }
 
    public void setFailureHandler(Consumer<JobFailure> failureHandler) {
        this.failureHandler = Objects.requireNonNull(failureHandler, "failureHandler");
    }
 
    public void register(BaseJobInterface<?> job, CronType cronType, ZoneId zone) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(cronType, "cronType");
        Objects.requireNonNull(zone, "zone");
        Long id = job.id(); // never null, see AbstractJob
        String name = job.name();
        String expression = job.cronExpression();
        Entry e = new Entry(job, id, name, cronType, zone);
        e.expression = expression;
        e.executionTime = parse(expression, cronType); // outside the lock
        Instant first = nextAfter(e.executionTime, zone, Instant.now())
                .orElseThrow(() -> new IllegalArgumentException("Cron never fires: " + expression));
 
        synchronized (lock) {
            ensureOpen();
            if (entries.putIfAbsent(id, e) != null) {
                throw new IllegalArgumentException("Job already registered: " + id);
            }
            arm(e, first);
        }
    }
 
    public void reschedule(Long jobId, String newExpression) {
        String expression = requireText(newExpression, "newExpression");
        Entry e;
        synchronized (lock) {
            ensureOpen();
            e = requireEntry(jobId);
        }
        apply(e, expression);
    }
 
    private void apply(Entry e, String expression) {
        ExecutionTime executionTime = parse(expression, e.cronType);
        Instant next = nextAfter(executionTime, e.zone, Instant.now())
                .orElseThrow(() -> new IllegalArgumentException("Cron never fires: " + expression));
        synchronized (lock) {
            ensureOpen();
            if (entries.get(e.id) != e) { // unregistered or replaced in the meantime
                throw new IllegalArgumentException("No such registered job: " + e.id);
            }
            e.expression = expression;
            e.executionTime = executionTime;
            e.generation++;
            if (e.run == null) {
                arm(e, next);
            }
        }
    }
 
    public boolean unregister(Long jobId) {
        Objects.requireNonNull(jobId, "jobId");
        Future<?> run;
        synchronized (lock) {
            Entry e = entries.remove(jobId);
            if (e == null) {
                return false;
            }
            cancelTimer(e);
            run = e.run;
        }
        if (run != null) {
            run.cancel(true); // interrupts only this run
        }
        return true;
    }
 
    public Optional<JobSnapshot> snapshot(Long jobId) {
        synchronized (lock) {
            Entry e = entries.get(jobId);
            if (e == null) {
                return Optional.empty();
            }
            boolean running = e.run != null;
            return Optional.of(new JobSnapshot(e.id, e.name, e.expression,
                    running ? JobState.RUNNING : JobState.SCHEDULED, true, running, e.generation));
        }
    }
 
    public int registeredJobCount() {
        synchronized (lock) {
            return entries.size();
        }
    }
 
    /** Runs in progress, including those of unregistered jobs and during shutdown. */
    public int activeJobCount() {
        return activeJobs.get();
    }
 
    public void shutdown() {
        if (insideJob.get() != null) {
            throw new IllegalStateException("A scheduled job cannot shut down and wait for its own scheduler");
        }
        synchronized (lock) {
            if (!closed) {
                closed = true;
                entries.clear();
                timer.shutdownNow();
                workers.shutdown(); // no interrupt
            }
        }
        boolean interrupted = false;
        while (true) { // every caller waits, also concurrent and repeated ones
            try {
                if (workers.awaitTermination(1, TimeUnit.DAYS)
                        && timer.awaitTermination(1, TimeUnit.DAYS)) {
                    break;
                }
            } catch (InterruptedException ex) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
 
    @Override
    public void close() {
        shutdown();
    }
 
    // ---- internals -------------------------------------------------------
 
    /** Caller holds the lock. */
    private void arm(Entry e, Instant due) {
        cancelTimer(e);
        e.due = due;
        sleep(e);
    }
 
    /** Caller holds the lock. */
    private void sleep(Entry e) {
        Duration delay = Duration.between(Instant.now(), e.due);
        if (delay.compareTo(MAX_SLEEP) > 0) {
            delay = MAX_SLEEP;
        }
        long token = ++e.token;
        e.timer = timer.schedule(() -> onTimer(e, token), delay.toNanos(), TimeUnit.NANOSECONDS);
    }
 
    /** Caller holds the lock. */
    private void cancelTimer(Entry e) {
        e.token++; // a timer task that already started becomes a no-op
        if (e.timer != null) {
            e.timer.cancel(false);
            e.timer = null;
        }
    }
 
    private void onTimer(Entry e, long token) {
        synchronized (lock) {
            if (closed || entries.get(e.id) != e || e.token != token) {
                return;
            }
            if (Instant.now().isBefore(e.due)) {
                sleep(e); // capped sleep, or the timer was ahead of the wall clock
                return;
            }
            e.timer = null;
            e.generation++;
            e.run = workers.submit(() -> execute(e));
        }
    }
 
    private void execute(Entry e) {
        insideJob.set(true);
        activeJobs.incrementAndGet();
        try {
            e.job.run();
        } catch (Throwable t) {
            Thread.interrupted(); // the failure handler must not inherit the interrupt
            report(e, t);
        } finally {
            activeJobs.decrementAndGet();
            try {
                finish(e);
            } catch (Throwable t) {
                report(e, t);
            }
        }
    }
 
    private void finish(Entry e) {
        synchronized (lock) {
            e.run = null;
            if (closed || entries.get(e.id) != e) {
                return;
            }
            // Never before the occurrence that just ran, even if the clock went back.
            Instant now = Instant.now();
            Instant after = now.isAfter(e.due) ? now : e.due;
            boolean armed = false;
            try {
                Optional<Instant> next = nextAfter(e.executionTime, e.zone, after);
                if (next.isPresent()) {
                    arm(e, next.get());
                    armed = true;
                }
            } finally {
                if (!armed) {
                    entries.remove(e.id);
                }
            }
        }
    }
 
    private void report(Entry e, Throwable failure) {
        try {
            failureHandler.accept(new JobFailure(e.id, e.name, Instant.now(), failure));
        } catch (Throwable handlerFailure) {
            System.err.println("Job failure handler itself failed:");
            handlerFailure.printStackTrace(System.err);
        }
    }
 
    private ExecutionTime parse(String expression, CronType type) {
        CronParser parser = parsers.computeIfAbsent(type,
                t -> new CronParser(CronDefinitionBuilder.instanceDefinitionFor(t)));
        return ExecutionTime.forCron(parser.parse(expression).validate());
    }
 
    private static Optional<Instant> nextAfter(ExecutionTime time, ZoneId zone, Instant after) {
        return time.nextExecution(after.atZone(zone)).map(java.time.ZonedDateTime::toInstant);
    }
 
    private Entry requireEntry(Long id) {
        Entry e = entries.get(Objects.requireNonNull(id, "jobId"));
        if (e == null) {
            throw new IllegalArgumentException("No such registered job: " + id);
        }
        return e;
    }
 
    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("Scheduler is shut down");
        }
    }
 
    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value;
    }
 
    private static final class Entry {
        final BaseJobInterface<?> job;
        final Long id;
        final String name;
        final CronType cronType;
        final ZoneId zone;
        String expression;
        ExecutionTime executionTime;
        Instant due;
        ScheduledFuture<?> timer;
        Future<?> run;
        long token;      // identifies the valid timer task
        long generation; // exposed in JobSnapshot
 
        Entry(BaseJobInterface<?> job, Long id, String name, CronType cronType, ZoneId zone) {
            this.job = job;
            this.id = id;
            this.name = name;
            this.cronType = cronType;
            this.zone = zone;
        }
    }
}