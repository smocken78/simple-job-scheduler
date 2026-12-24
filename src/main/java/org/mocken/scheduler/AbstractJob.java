package org.mocken.scheduler;


import java.util.Objects;
 
/** Base class of all jobs. Subclasses implement run() and read getObject(). */
public abstract non-sealed class AbstractJob<T> implements BaseJobInterface<T> {
    private final Long id;
    private final String name;
    private final String cronExpression;
    private volatile T object; 
 
    protected AbstractJob(Long id, String name, String cronExpression) {
        this.id = Objects.requireNonNull(id, "id");
        this.name = requireText(name, "name");
        this.cronExpression = requireText(cronExpression, "cronExpression");
    }
 
    protected AbstractJob(Long id, String name, String cronExpression, T object) {
        this(id, name, cronExpression);
        this.object = object;
    }
 
    @Override
    public final Long id() {
        return id;
    }
 
    @Override
    public final String name() {
        return name;
    }
 
    @Override
    public final String cronExpression() {
        return cronExpression;
    }
 
    public final T getObject() {
        return object;
    }
 
    @Override
    public final void setObject(T object) {
        this.object = object;
    }
 
    private static String requireText(String value, String field) {
        Objects.requireNonNull(value, field);
        if (value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value;
    }
}