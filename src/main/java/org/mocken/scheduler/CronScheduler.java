package org.mocken.scheduler;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.field.CronFieldName;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.zone.ZoneOffsetTransition;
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
 * <li>All mutable state is guarded by {@code lock}. User code and logging are
 * never invoked while it is held.</li>
 * <li>A job never overlaps with itself. Occurrences that fall into a running
 * execution are skipped. Missed occurrences are not replayed.</li>
 * <li>stop: no further runs; a current run finishes and is not
 * interrupted.</li>
 * <li>remove: like stop, and the job is unloaded. While its current run is
 * still active, the id cannot be registered again.</li>
 * <li>reschedule: takes effect immediately, or after the current run.</li>
 * <li>A job whose expression has no further occurrence is stopped.</li>
 * <li>DST, hour field starting with "*": follows real time.</li>
 * <li>DST, fixed hours: a time in the spring gap runs shifted by the gap (02:30
 * at 03:30), a doubled autumn time runs only the first time.</li>
 * </ul>
 */
public final class CronScheduler {
	private static final System.Logger LOG = System.getLogger(CronScheduler.class.getName());
	/** Upper bound for one sleep, so that wall clock changes are noticed. */
	private static final Duration MAX_SLEEP = Duration.ofSeconds(10);

	private final Object lock = new Object();
	private final Map<Long, Entry> entries = new HashMap<>(); // guarded by lock
	private boolean closed; // guarded by lock

	private final Map<CronType, CronParser> parsers = new ConcurrentHashMap<>();
	private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1,
			Thread.ofPlatform().name("cron-timer").daemon(false).factory());
	private final ExecutorService workers = Executors
			.newThreadPerTaskExecutor(Thread.ofVirtual().name("cron-job-", 0).factory());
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
		e.schedule = parse(e.expression, cronType); // outside the lock
		Instant first = requireNext(e.schedule, zone, e.expression);

		synchronized (lock) {
			ensureOpen();
			Entry existing = entries.putIfAbsent(job.id(), e);
			if (existing != null) {
				if (existing.removed) {
					throw new IllegalStateException("Removed job is still running: " + job.id());
				}
				throw new IllegalArgumentException("Job already registered: " + job.id());
			}
			arm(e, first);
		}
	}

	/** All jobs, ordered by id. */
	public List<JobSnapshot> jobs() {
		synchronized (lock) {
			return entries.values().stream().filter(e -> !e.removed)
					.sorted(Comparator.comparing((Entry e) -> e.job.id())).map(CronScheduler::snapshotOf).toList();
		}
	}

	public Optional<JobSnapshot> snapshot(Long jobId) {
		synchronized (lock) {
			return Optional.ofNullable(entries.get(jobId)).filter(e -> !e.removed).map(CronScheduler::snapshotOf);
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
			Instant next = requireNext(e.schedule, e.zone, e.expression);
			e.stopped = false;
			if (!e.running) {
				arm(e, next);
			}
		}
	}

	/** No further runs. A current run finishes and is not interrupted. */
	public void stop(Long jobId) {
		synchronized (lock) {
			ensureOpen();
			halt(requireEntry(jobId));
		}
	}

	/**
	 * Like {@link #stop(Long)}, but interrupts the current run if it is still
	 * running after the given time. Returns immediately. Interruption is
	 * cooperative: a job that ignores it keeps running.
	 */
	public void stop(Long jobId, long abortAfterMillis) {
		if (abortAfterMillis < 0) {
			throw new IllegalArgumentException("abortAfterMillis must not be negative");
		}
		synchronized (lock) {
			ensureOpen();
			Entry e = requireEntry(jobId);
			halt(e);
			if (e.running) {
				long run = e.runNumber; // never hits a later run
				timer.schedule(() -> abort(e, run), abortAfterMillis, TimeUnit.MILLISECONDS);
			}
		}
	}

	/**
	 * Unloads a job: no further runs, and it is no longer listed. A current run
	 * finishes and is not interrupted. The id is free once that run has ended.
	 */
	public void remove(Long jobId) {
		synchronized (lock) {
			ensureOpen();
			discard(requireEntry(jobId));
		}
	}

	/**
	 * Like {@link #remove(Long)}, but interrupts the current run if it is still
	 * running after the given time. See {@link #stop(Long, long)}.
	 */
	public void remove(Long jobId, long abortAfterMillis) {
		synchronized (lock) {
			stop(jobId, abortAfterMillis); // validates, halts, schedules the abort
			discard(requireEntry(jobId));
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
		Schedule schedule = parse(expression, e.cronType);
		Instant next = requireNext(schedule, e.zone, expression);
		synchronized (lock) {
			ensureOpen();
			if (requireEntry(jobId) != e) {
				throw new IllegalArgumentException("Job was replaced meanwhile: " + jobId);
			}
			e.expression = expression;
			e.schedule = schedule;
			if (!e.stopped && !e.running) {
				arm(e, next);
			}
		}
	}

	/**
	 * End of the application: waits up to one minute for running jobs, then
	 * interrupts them. A job that ignores the interrupt is abandoned.
	 */
	public void close() {
		if (insideJob.get() != null) {
			throw new IllegalStateException("A job cannot close the scheduler it runs in");
		}
		synchronized (lock) {
			if (!closed) {
				closed = true;
				entries.clear();
				timer.shutdownNow();
				workers.shutdown(); // no interrupt yet
			}
		}
		try {
			if (!workers.awaitTermination(1, TimeUnit.MINUTES)) {
				LOG.log(System.Logger.Level.WARNING, "Jobs still running after 1 minute, interrupting them");
				workers.shutdownNow();
				if (!workers.awaitTermination(10, TimeUnit.SECONDS)) {
					LOG.log(System.Logger.Level.ERROR, "Some jobs ignore the interrupt");
				}
			}
		} catch (InterruptedException ex) {
			workers.shutdownNow(); // the caller wants to stop waiting
			Thread.currentThread().interrupt();
		}
	}

	// ---- internals -------------------------------------------------------

	/** Caller holds the lock. */
	private void halt(Entry e) {
		e.stopped = true;
		cancelTimer(e);
	}

	/** Caller holds the lock. */
	private void discard(Entry e) {
		halt(e);
		if (e.running) {
			e.removed = true; // finish() unloads it
		} else {
			entries.remove(e.job.id());
		}
	}

	private void abort(Entry e, long run) {
		synchronized (lock) {
			if (!e.running || e.runNumber != run) {
				return;
			}
			if (e.worker != null) {
				e.worker.interrupt();
			} else {
				e.abortRequested = true; // dispatched, but not yet started
			}
		}
	}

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
			e.lastExecution = Instant.now();
			e.runNumber++;
			e.abortRequested = false;
			workers.execute(() -> execute(e));
		}
	}

	private void execute(Entry e) {
		insideJob.set(true);
		try {
			synchronized (lock) {
				if (e.abortRequested) {
					return; // finally still runs
				}
				e.worker = Thread.currentThread();
			}
			e.job.run();
		} catch (Throwable t) {
			release(e);
			Thread.interrupted(); // logging must not inherit an interrupt
			report(e, t);
		} finally {
			release(e);
			try {
				finish(e);
			} catch (Throwable t) {
				report(e, t);
			}
		}
	}

	/** After this, abort() cannot interrupt the thread anymore. */
	private void release(Entry e) {
		synchronized (lock) {
			e.worker = null;
		}
	}

	/**
	 * Plans the next run. The cron calculation happens outside the lock; the job
	 * counts as running until then, so nobody else arms it meanwhile.
	 */
	private void finish(Entry e) {
		while (true) {
			Schedule schedule;
			Instant after;
			synchronized (lock) {
				if (e.removed || closed || e.stopped) {
					e.running = false;
					if (e.removed) {
						entries.remove(e.job.id(), e);
					}
					return;
				}
				schedule = e.schedule;
				// Never before the occurrence that just ran, even if the clock went back.
				Instant now = Instant.now();
				after = now.isAfter(e.due) ? now : e.due;
			}
			Optional<Instant> next = Optional.empty();
			Throwable failure = null;
			try {
				next = nextAfter(schedule, e.zone, after);
			} catch (Throwable t) {
				failure = t;
			}
			synchronized (lock) {
				boolean idle = e.removed || closed || e.stopped;
				if (!idle && e.schedule != schedule) {
					continue; // rescheduled meanwhile
				}
				e.running = false;
				if (e.removed) {
					entries.remove(e.job.id(), e);
				} else if (!idle) {
					next.ifPresentOrElse(due -> arm(e, due), () -> e.stopped = true);
				}
			}
			if (failure != null) {
				report(e, failure);
			}
			return;
		}
	}

	private void report(Entry e, Throwable failure) {
		LOG.log(System.Logger.Level.ERROR, "Job " + e.job.id() + " (" + e.job.name() + ") failed", failure);
	}

	private Schedule parse(String expression, CronType type) {
		CronParser parser = parsers.computeIfAbsent(type,
				t -> new CronParser(CronDefinitionBuilder.instanceDefinitionFor(t)));
		Cron cron = parser.parse(expression).validate();
		boolean everyHour = cron.retrieve(CronFieldName.HOUR).getExpression().asString().startsWith("*");
		return new Schedule(ExecutionTime.forCron(cron), everyHour);
	}

	/** First occurrence strictly after the given instant, with DST handling. */
	private static Optional<Instant> nextAfter(Schedule schedule, ZoneId zone, Instant after) {
		if (schedule.everyHour()) { // interval jobs follow real time
			return schedule.time().nextExecution(after.atZone(zone)).map(ZonedDateTime::toInstant);
		}
		// Fixed hours: calculate in local time, UTC serves as a calendar without gaps.
		LocalDateTime start = LocalDateTime.ofInstant(after, zone);
		ZoneOffsetTransition last = zone.getRules().previousTransition(after.plusNanos(1)); // includes "at"
		if (last != null && Duration.between(last.getInstant(), after).toHours() < 2) {
			start = start.minusHours(1); // just after a transition: also see shifted times
		}
		ZonedDateTime local = start.atZone(ZoneOffset.UTC);
		Optional<ZonedDateTime> next;
		while ((next = schedule.time().nextExecution(local)).isPresent()) {
			local = next.get();
			// gap: moved forward, overlap: the earlier instant
			Instant real = ZonedDateTime.of(local.toLocalDateTime(), zone).toInstant();
			if (real.isAfter(after)) {
				return Optional.of(real);
			}
		}
		return Optional.empty();
	}

	private static Instant requireNext(Schedule schedule, ZoneId zone, String expression) {
		return nextAfter(schedule, zone, Instant.now())
				.orElseThrow(() -> new IllegalArgumentException("Cron never fires: " + expression));
	}

	private static JobSnapshot snapshotOf(Entry e) {
		JobState state = e.stopped ? JobState.STOPPED : e.running ? JobState.RUNNING : JobState.SCHEDULED;
		return new JobSnapshot(e.job.id(), e.job.name(), e.expression, state, e.running, nextOf(e, state),
				e.lastExecution);
	}

	/** Caller holds the lock. */
	private static Instant nextOf(Entry e, JobState state) {
		return switch (state) {
		case SCHEDULED -> e.due;
		// not armed: calculate like finish(), occurrences during the run are skipped
		case RUNNING -> {
			Instant now = Instant.now();
			yield nextAfter(e.schedule, e.zone, now.isAfter(e.due) ? now : e.due).orElse(null);
		}
		case STOPPED -> null;
		};
	}

	private Entry requireEntry(Long id) {
		Entry e = entries.get(Objects.requireNonNull(id, "jobId"));
		if (e == null || e.removed) {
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

	private record Schedule(ExecutionTime time, boolean everyHour) {
	}

	private static final class Entry {
		final AbstractJob<?> job;
		final CronType cronType;
		final ZoneId zone;
		String expression;
		Schedule schedule;
		Instant due;
		Instant lastExecution; // null until the first run
		ScheduledFuture<?> timer;
		boolean running;
		boolean stopped;
		boolean removed; // unloaded, but the current run is still active
		long token; // identifies the valid timer task
		long runNumber;
		Thread worker; // set while job.run() executes
		boolean abortRequested;

		Entry(AbstractJob<?> job, CronType cronType, ZoneId zone) {
			this.job = job;
			this.cronType = cronType;
			this.zone = zone;
		}
	}
}