# Simple Job Scheduler

[English](README.md)

Ein kleiner, threadsicherer In-Memory-Cron-Scheduler für Java. Ein Timer-Thread, ein virtueller Thread pro Lauf, das Parsen der Cron-Ausdrücke übernimmt [cron-utils](https://github.com/jmrozanec/cron-utils).

## Voraussetzungen

- Java 25 oder neuer
- cron-utils 9.2.1 (transitive Abhängigkeit)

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
implementation 'org.mocken.scheduler:simple-job-scheduler:0.0.2'
```

## Schnellstart

Jobs leiten von `AbstractJob<T>` ab. `T` ist ein optionales Objekt, das der Job über den Konstruktor oder `setObject` erhält.

```java
import com.cronutils.model.CronType;
import org.mocken.scheduler.AbstractJob;
import org.mocken.scheduler.CronScheduler;

import java.time.ZoneId;

public class Example {

    static final class ReportJob extends AbstractJob<String> {
        ReportJob() {
            super(1L, "report", "0 0 3 * * ?", "daily"); // id, Name, Cron, Objekt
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
        scheduler.stop(1L);        // ein laufender Job arbeitet zu Ende
        scheduler.start(1L);
        scheduler.stop(1L, 5000);  // nach 5 s unterbrechen, falls er noch läuft

        scheduler.close();         // nur beim Beenden der Anwendung
    }
}
```

Der Timer-Thread hält die JVM am Leben, bis `close()` aufgerufen wird.

## API

| Methode | Zweck |
|---|---|
| `getInstance()` | der gemeinsame Scheduler |
| `register(job, cronType, zone)` | Job laden und starten |
| `jobs()`, `snapshot(id)` | Jobs, Status und nächste Ausführung anzeigen |
| `start(id)` | angehaltenen Job fortsetzen |
| `stop(id)` | keine weiteren Läufe, ein laufender arbeitet zu Ende |
| `stop(id, abortAfterMillis)` | wie oben, unterbricht den Lauf nach der angegebenen Zeit |
| `remove(id)`, `remove(id, abortAfterMillis)` | Job entladen, ein laufender Durchlauf wird wie bei `stop` behandelt |
| `reschedule(id, ausdruck)` | Zeitplan ändern |
| `close()` | endgültig herunterfahren |

`CronType` wählt den Dialekt pro Job, zum Beispiel `UNIX`, `QUARTZ` oder `SPRING`.

## Verhalten

- **Keine Überlappung:** Ein Job läuft nie zweimal gleichzeitig. Verschiedene Jobs laufen ohne Obergrenze parallel.
- **Löschen:** Ein gelöschter Job verschwindet sofort aus `jobs()`. Seine ID ist erst nach Ende eines laufenden Durchlaufs wieder frei, vorher wirft `register` eine `IllegalStateException`.
- **Verpasste Termine** werden nicht nachgeholt.
- **Fehler** werden über `System.Logger` geloggt. Der Job bleibt eingeplant.
- **Unterbrechen** ist kooperativ. Ein Job, der den Interrupt ignoriert, läuft weiter.
- **Herunterfahren:** `close()` wartet bis zu eine Minute auf laufende Jobs, unterbricht sie und wartet weitere 10 Sekunden. Aus einem Job heraus darf es nicht aufgerufen werden.
- **Änderungen der Systemuhr** werden innerhalb von etwa 10 Sekunden erkannt.

### Sommer- und Winterzeit

| Stundenfeld | Frühjahr (Stunde fehlt) | Herbst (Stunde doppelt) |
|---|---|---|
| fest, z. B. `0 30 2 * * ?` | läuft verschoben (02:30 um 03:30) | läuft nur beim ersten Mal |
| beginnt mit `*`, z. B. `0 0/30 * * * ?` | folgt der echten Zeit | läuft in beiden Stunden |

## CDI (Tomcat, JBoss/WildFly)

Der Container schließt den Scheduler beim Undeploy:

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

Der Scheduler erzeugt eigene Threads. Der Application-Server verwaltet sie nicht, in einem Job ist daher kein Verlass auf JNDI-, Security- oder Request-Kontext.

## Grenzen

- Jobs und Zeitplanänderungen liegen im Speicher und sind nach einem Neustart weg.
- Ein Scheduler pro Classloader. Jedes WAR, das die Bibliothek mitbringt, hat seinen eigenen.
- Kein Clustering: Jeder Knoten führt jeden Job aus. Die Abstimmung ist Sache des Jobs.

## Bauen

```bash
mvn clean verify
```

## Lizenz

[MIT](LICENSE)