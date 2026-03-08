# CLAUDE.md - AI Assistant Guide for examples-java

## Project Overview

This repository contains **Java code examples** for the O'Reilly book
["Stream Processing with Apache Flink"](http://shop.oreilly.com/product/0636920057321.do)
by Fabian Hueske and Vasia Kalavri.

**Status:** Incomplete — examples are being translated chapter-by-chapter from the
[complete Scala counterpart](https://github.com/streaming-with-flink/examples-scala).
Currently chapters 1, 5, and 6 have Java examples.

---

## Repository Structure

```
examples-java/
├── pom.xml                          # Maven build configuration
├── README.md
├── src/
│   └── main/
│       ├── java/
│       │   └── io/github/streamingwithflink/
│       │       ├── chapter1/        # Introductory examples
│       │       ├── chapter5/        # Transformation operations
│       │       │   └── util/        # Chapter 5 helpers (Alert, SmokeLevel)
│       │       ├── chapter6/        # Windowing and state management
│       │       └── util/            # Shared utilities (SensorReading, SensorSource)
│       └── resources/
│           └── log4j.properties     # Logging configuration
```

### Key Source Files

| File | Purpose |
|------|---------|
| `util/SensorReading.java` | POJO for sensor data (id, timestamp, temperature) |
| `util/SensorSource.java` | `RichParallelSourceFunction` generating random readings |
| `util/SensorTimeAssigner.java` | Watermark/timestamp extractor for event-time processing |
| `chapter1/AverageSensorReadings.java` | Window aggregation — intro example |
| `chapter5/BasicTransformations.java` | `filter`, `map`, `flatMap` demos |
| `chapter5/KeyedTransformations.java` | Keyed stream operations |
| `chapter5/MultiStreamTransformations.java` | `union`, `connect`, split |
| `chapter5/RollingSum.java` | Stateful rolling aggregation |
| `chapter6/CustomWindow.java` | Custom window assigner + trigger |
| `chapter6/CoProcessFunctionTimers.java` | Timer-based co-process function |

---

## Build System

**Tool:** Maven 3.x
**Java version:** 1.8 (source and target)
**Key properties** (defined in `pom.xml`):

```xml
<flink.version>1.7.1</flink.version>
<java.version>1.8</java.version>
<scala.binary.version>2.12</scala.binary.version>
```

### Common Maven Commands

```bash
# Compile the project
mvn compile

# Build a fat JAR (outputs to target/examples-java-1.0.jar)
mvn package

# Clean build artifacts
mvn clean

# Clean then build
mvn clean package

# Skip tests (no tests exist currently)
mvn package -DskipTests
```

### Fat JAR / Shading

The `maven-shade-plugin` (v3.0.0) creates an uber-JAR at `target/examples-java-1.0.jar`
during `mvn package`. It excludes Flink's own shaded libraries and logging to avoid
classpath conflicts when submitting to a Flink cluster.

**Main class configured in shade plugin:** `io.github.streamingwithflink.StreamingJob`
(placeholder — each example has its own `main` method).

---

## Dependencies

### Apache Flink (scope: `provided`)

These are excluded from the fat JAR because a real Flink cluster provides them at runtime.
When running from an IDE, use the `add-dependencies-for-IDEA` Maven profile.

| Artifact | Version |
|----------|---------|
| `flink-java` | 1.7.1 |
| `flink-streaming-java_2.12` | 1.7.1 |
| `flink-runtime-web_2.12` | 1.7.1 |

### Other Dependencies

| Artifact | Scope | Purpose |
|----------|-------|---------|
| `flink-queryable-state-runtime_2.12:1.7.1` | compile | Queryable state examples |
| `flink-queryable-state-client-java_2.12:1.7.1` | compile | Queryable state client |
| `derby:10.13.1.1` | provided | Sink connector example (local mode only) |
| `slf4j-log4j12:1.7.25` | runtime | Logging bridge |
| `log4j:1.2.17` | runtime | Log4j implementation |

---

## Running Examples

Each example class has a `main` method and can be run directly from an IDE or via:

```bash
# Submit to a running Flink cluster
flink run target/examples-java-1.0.jar --class io.github.streamingwithflink.chapter1.AverageSensorReadings

# Run locally from IDE (requires add-dependencies-for-IDEA profile)
# IntelliJ auto-activates this profile when the idea.version property is set
```

**Derby sink example** — can only run in local mode; submitting to a cluster will fail.

---

## Code Conventions

### Package Naming

All classes live under `io.github.streamingwithflink`. New chapter examples go in:
```
io.github.streamingwithflink.chapter<N>
```
Shared helpers for a chapter go in:
```
io.github.streamingwithflink.chapter<N>.util
```
Cross-chapter utilities go in:
```
io.github.streamingwithflink.util
```

### Flink API Patterns

1. **Source functions** extend `RichParallelSourceFunction<T>`. Set `running = false` in
   `cancel()` and loop on `running` in `run()`.

2. **POJOs** (like `SensorReading`) need a no-arg constructor and public fields (or
   getters/setters) for Flink's serializer to work correctly.

3. **Time semantics** — examples default to **event time**:
   ```java
   env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);
   ```
   Watermarks are assigned via `BoundedOutOfOrdernessTimestampExtractor`.

4. **Lambda vs. anonymous class** — The codebase uses both styles. Prefer lambdas for
   simple, single-method interfaces (`MapFunction`, `FilterFunction`). Use named inner
   classes or anonymous classes when the function needs state or multiple overrides.

5. **Custom windows** — Implement `WindowAssigner<T, W>` and pair with a custom
   `Trigger<T, W>`. See `chapter6/CustomWindow.java` as a reference.

6. **State** — Use `ValueState<T>` (obtained via `getRuntimeContext().getState(...)`)
   inside `RichFunction` subclasses.

### Logging

Use SLF4J (not `System.out`):
```java
private static final Logger LOG = LoggerFactory.getLogger(MyClass.class);
```

Log4j is configured in `src/main/resources/log4j.properties` at INFO level.

---

## Adding New Chapter Examples

1. Create a package: `src/main/java/io/github/streamingwithflink/chapter<N>/`
2. Add utility classes (if needed) in a `util/` sub-package.
3. Each runnable example should have its own `public static void main(String[] args)`.
4. Follow the `SensorSource` / `SensorReading` pattern for data generation unless the
   chapter specifically introduces a different source.
5. No test infrastructure currently exists — test manually by running `main` locally.

---

## IDE Setup

### IntelliJ IDEA

The `add-dependencies-for-IDEA` Maven profile in `pom.xml` changes Flink dependencies
from `provided` to `compile` scope so the IDE can resolve them. It activates automatically
when IntelliJ sets the `idea.version` property.

To activate manually:
- Open **Maven** tool window → **Profiles** → check `add-dependencies-for-IDEA`

### Eclipse

The `lifecycle-mapping` plugin configuration suppresses Eclipse M2E warnings for the
shade and compiler plugin executions. No extra setup is needed.

---

## What Does Not Exist (Yet)

- Unit or integration tests (`src/test/` directory is absent)
- CI/CD pipeline (no `.github/workflows/`, `Jenkinsfile`, etc.)
- Chapters 2, 3, 4, 7+ Java examples (only Scala versions available)
- A `StreamingJob.java` class (referenced in shade plugin `<mainClass>` but not present)

---

## License

Apache License 2.0 — see `LICENSE` file.
