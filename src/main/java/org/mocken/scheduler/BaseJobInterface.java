package org.mocken.scheduler;


/**
 * A recurring job. id, name and cronExpression are never null and do not change;
 * a new schedule is published with CronScheduler.reschedule(id, expression).
 */
public sealed interface BaseJobInterface<T> permits AbstractJob {
    Long id();
 
    String name();
 
    /** The initial expression. The current one is in CronScheduler.snapshot(id). */
    String cronExpression();
 
    void setObject(T object);
 
    void run() throws Exception;
}