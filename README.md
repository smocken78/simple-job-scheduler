# Simple Job Scheduler
 
[Deutsch](README.de.md)
 
A small, thread-safe in-memory cron scheduler for Java. One timer thread, one virtual thread per run, cron parsing by [cron-utils](https://github.com/jmrozanec/cron-utils).
 
## Requirements
 
- Java 25 or newer
- cron-utils 9.2.1 (transitive dependency)
 
## Installation
 
```xml
<dependency>
    <groupId>org.mocken.scheduler</groupId>
    <artifactId>simple-job-scheduler</artifactId>
    <version>0.0.3</version>
</dependency>
```
 
Gradle:
 
```groovy
implementation 'org.mocken.scheduler:simple-job-scheduler:0.0.3'
```
 
## Quick start
 
Jobs extend `AbstractJob<T>`. `T` is an optional object handed to the job through the constructor or `setObject`.
 
```java
import com.cronutils.model.CronType;
import org.mocken.scheduler.AbstractJob;
import org.mocken.scheduler.CronScheduler;
 
import java.time.ZoneId;
 
public class Example {
 
    static final class ReportJob extends AbstractJob<String> {
        ReportJob() {
            super(1L, "report", "0 0 3 * * ?", "daily"); // id, name, cron, object
        }
 
        @Override
        public void run() throws Exception {
            System.out.println("Creating report: " + getObject());
        }
    }
 
    public static void main(String[] args) {
        CronScheduler scheduler = CronScheduler.getInstance();
        scheduler.register(new ReportJob(), CronType.QUARTZ, ZoneId.of("Europe/Berlin"));
 
        scheduler.jobs().forEach(System.out::println);
        scheduler.reschedule(1L, "0 30 4 * * ?");
        scheduler.stop(1L);        // a running job finishes
        scheduler.start(1L);
        scheduler.stop(1L, 5000);  // interrupt if still running after 5 s
 
        scheduler.close();         // only when the application ends
    }
}
```
 
The timer thread keeps the JVM alive until `close()` is called.
 
## API
 
| Method | Purpose |
|---|---|
| `getInstance()` | the shared scheduler |
| `register(job, cronType, zone)` | load a job and start its schedule |
| `jobs()`, `snapshot(id)` | show jobs, state and next execution |
| `start(id)` | resume a stopped job |
| `stop(id)` | no further runs, a current run finishes |
| `stop(id, abortAfterMillis)` | as above, interrupts the run after the given time |
| `remove(id)`, `remove(id, abortAfterMillis)` | unload a job, with the same handling of a current run as `stop` |
| `reschedule(id, expression)` | change the schedule |
| `close()` | shut down for good |
 
`CronType` selects the dialect per job, for example `UNIX`, `QUARTZ` or `SPRING`.
 
## Behaviour
 
- **No overlap:** a job never runs twice at the same time. Different jobs run in parallel without a limit.
- **Removal:** a removed job disappears from `jobs()` at once. Its id can be registered again after a current run has ended, before that `register` throws `IllegalStateException`.
- **Missed runs** are not replayed.
- **Errors** are logged through `System.Logger`. The job stays scheduled.
- **Interruption** is cooperative. A job that ignores it keeps running.
- **Shutdown:** `close()` waits up to one minute for running jobs, interrupts them and waits another 10 seconds. It must not be called from a job.
- **Wall clock changes** are picked up within about 10 seconds.
 
### Daylight saving time
 
| Hour field | Spring (hour is missing) | Autumn (hour occurs twice) |
|---|---|---|
| fixed, e.g. `0 30 2 * * ?` | runs shifted (02:30 at 03:30) | runs the first time only |
| starts with `*`, e.g. `0 0/30 * * * ?` | follows real time | runs in both hours |
 
## CDI (Tomcat, JBoss/WildFly)
 
Let the container close the scheduler on undeploy:
 
```java
@ApplicationScoped
public class CronSchedulerProducer {
 
    @Produces
    @Singleton
    CronScheduler create() {
        return CronScheduler.getInstance();
    }
 
    void destroy(@Disposes CronScheduler scheduler) {
        scheduler.close();
    }
}
```
 
The scheduler creates its own threads. They are not managed by the application server, so do not rely on JNDI, security or request context inside a job.
 
## Limitations
 
- Jobs and schedule changes are kept in memory and are lost on restart.
- One scheduler per class loader. Each WAR that bundles the library has its own.
- No clustering: every node runs every job. Coordination is up to the job.
 
## Build
 
```bash
mvn clean verify
```
 
## License
 
[MIT](LICENSE)
