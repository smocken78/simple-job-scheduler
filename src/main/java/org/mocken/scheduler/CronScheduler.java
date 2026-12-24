package org.mocken.scheduler;
 
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
 
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
 
/**
 * In-memory cron scheduler: one timer thread, one virtual thread per run.
 * Singleton: the private constructor guarantees one instance per classloader,
 * obtained with {@link #getInstance()}.
 *
 * <ul>
 *   <li>All mutable state is guarded by {@code lock}. User code and logging
 *       are never invoked while it is held.</li>
 *   <li>A job never overlaps with itself. Occurrences that fall into a running
 *       execution are skipped. Missed occurrences are not replayed.</li>
 *   <li>stop: no further runs; a current run finishes and is not interrupted.</li>
 *   <li>reschedule: takes effect immediately, or after the current run.</li>
 *   <li>A job whose expression has no further occurrence is stopped.</li>
 *   <li>DST follows cron-utils: a time inside the spring gap may be skipped.</li>
 * </ul>
 */
public final class CronScheduler {
    private static final System.Logger LOG = System.getLogger(CronScheduler.class.getName());
    /** Upper bound for one sleep, so that wall clock changes are noticed. */
    private static final Duration MAX_SLEEP = Duration.ofSeconds(10);
 
    private final Object lock = new Object();
    private final Map<Long, Entry> entries = new HashMap<>();          // guarded by lock
    private boolean closed;                                              // guarded by lock
 
    private final Map<CronType, CronParser> parsers = new ConcurrentHashMap<>();
    private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(
            1, Thread.ofPlatform().name("cron-timer").daemon(false).factory());
    private final ExecutorService workers = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("cron-job-", 0).factory());
    private final ThreadLocal<Boolean> insideJob = new ThreadLocal<>();
 
    private static final class Holder { // created lazily and thread-safe by the JVM
        static final CronScheduler INSTANCE = new CronScheduler();
    }
 
    public static CronScheduler getInstance() {
        return Holder.INSTANCE;
    }
 
    private CronScheduler() {
        timer.setRemoveOnCancelPolicy(true); // cancelled triggers must not pile up
    }
 
    /** Loads a job and starts its schedule. */
    public void register(AbstractJob<?> job, CronType cronType, ZoneId zone) {
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(cronType, "cronType");
        Objects.requireNonNull(zone, "zone");
        Entry e = new Entry(job, cronType, zone);
        e.expression = job.cronExpression();
        e.executionTime = parse(e.expression, cronType); // outside the lock
        Instant first = requireNext(e.executionTime, zone, e.expression);
 
        synchronized (lock) {
            ensureOpen();
            if (entries.putIfAbsent(job.id(), e) != null) {
                throw new IllegalArgumentException("Job already registered: " + job.id());
            }
            arm(e, first);
        }
    }
 
    /** All jobs, ordered by id. */
    public List<JobSnapshot> jobs() {
        synchronized (lock) {
            return entries.values().stream()
                    .sorted(Comparator.comparing((Entry e) -> e.job.id()))
                    .map(CronScheduler::snapshotOf)
                    .toList();
        }
    }
 
    public Optional<JobSnapshot> snapshot(Long jobId) {
        synchronized (lock) {
            return Optional.ofNullable(entries.get(jobId)).map(CronScheduler::snapshotOf);
        }
    }
 
    /** Resumes a stopped job. No effect if it is already started. */
    public void start(Long jobId) {
        synchronized (lock) {
            ensureOpen();
            Entry e = requireEntry(jobId);
            if (!e.stopped) {
                return;
            }
            Instant next = requireNext(e.executionTime, e.zone, e.expression);
            e.stopped = false;
            if (!e.running) {
                arm(e, next);
            }
        }
    }
 
    public void stop(Long jobId) {
        synchronized (lock) {
            ensureOpen();
            Entry e = requireEntry(jobId);
            e.stopped = true;
            cancelTimer(e);
        }
    }
 
    /** A stopped job stays stopped and uses the new expression after start. */
    public void reschedule(Long jobId, String newExpression) {
        String expression = requireText(newExpression, "newExpression");
        Entry e;
        synchronized (lock) {
            ensureOpen();
            e = requireEntry(jobId);
        }
        ExecutionTime executionTime = parse(expression, e.cronType);
        Instant next = requireNext(executionTime, e.zone, expression);
        synchronized (lock) {
            ensureOpen();
            e.expression = expression;
            e.executionTime = executionTime;
            if (!e.stopped && !e.running) {
                arm(e, next);
            }
        }
    }
 
    /** End of the application: waits for running jobs, does not interrupt them. */
    public void close() {
        if (insideJob.get() != null) {
            throw new IllegalStateException("A job cannot close the scheduler it runs in");
        }
        synchronized (lock) {
            if (!closed) {
                closed = true;
                entries.clear();
                timer.shutdownNow();
                workers.shutdown(); 
            }
        }
        boolean interrupted = false;
        while (true) { 
            try {
                if (workers.awaitTermination(1, TimeUnit.MINUTES)
                        && timer.awaitTermination(1, TimeUnit.MINUTES)) {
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
            if (closed || e.token != token) {
                return;
            }
            if (Instant.now().isBefore(e.due)) {
                sleep(e); // capped sleep, or the timer was ahead of the wall clock
                return;
            }
            e.timer = null;
            e.running = true;
            workers.execute(() -> execute(e));
        }
    }
 
    private void execute(Entry e) {
        insideJob.set(true);
        try {
            e.job.run();
        } catch (Throwable t) {
            Thread.interrupted(); // the failure handler must not inherit an interrupt
            report(e, t);
        } finally {
            try {
                finish(e);
            } catch (Throwable t) {
                report(e, t);
            }
        }
    }
 
    private void finish(Entry e) {
        synchronized (lock) {
            e.running = false;
            if (closed || e.stopped) {
                return;
            }
            // Never before the occurrence that just ran, even if the clock went back.
            Instant now = Instant.now();
            Instant after = now.isAfter(e.due) ? now : e.due;
            e.stopped = true; // remains so if there is no next occurrence
            nextAfter(e.executionTime, e.zone, after).ifPresent(next -> {
                e.stopped = false;
                arm(e, next);
            });
        }
    }
 
    private void report(Entry e, Throwable failure) {
        LOG.log(System.Logger.Level.ERROR,
                "Job " + e.job.id() + " (" + e.job.name() + ") failed", failure);
    }
 
    private ExecutionTime parse(String expression, CronType type) {
        CronParser parser = parsers.computeIfAbsent(type,
                t -> new CronParser(CronDefinitionBuilder.instanceDefinitionFor(t)));
        return ExecutionTime.forCron(parser.parse(expression).validate());
    }
 
    private static Optional<Instant> nextAfter(ExecutionTime time, ZoneId zone, Instant after) {
        return time.nextExecution(after.atZone(zone)).map(java.time.ZonedDateTime::toInstant);
    }
 
    private static Instant requireNext(ExecutionTime time, ZoneId zone, String expression) {
        return nextAfter(time, zone, Instant.now())
                .orElseThrow(() -> new IllegalArgumentException("Cron never fires: " + expression));
    }
 
    private static JobSnapshot snapshotOf(Entry e) {
        JobState state = e.stopped ? JobState.STOPPED
                : e.running ? JobState.RUNNING : JobState.SCHEDULED;
        return new JobSnapshot(e.job.id(), e.job.name(), e.expression, state, e.running,
                state == JobState.SCHEDULED ? e.due : null);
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
        final AbstractJob<?> job;
        final CronType cronType;
        final ZoneId zone;
        String expression;
        ExecutionTime executionTime;
        Instant due;
        ScheduledFuture<?> timer;
        boolean running;
        boolean stopped;
        long token; // identifies the valid timer task
 
        Entry(AbstractJob<?> job, CronType cronType, ZoneId zone) {
            this.job = job;
            this.cronType = cronType;
            this.zone = zone;
        }
    }
}
 