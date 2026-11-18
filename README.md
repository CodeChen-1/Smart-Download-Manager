# Smart Download Manager

A Java learning project for building a command-line download manager while learning concurrency step by step.

## Current state

This is the project scaffold. The entry point currently prints a ready message; file downloading is not implemented yet.

## Learning path

1. Model and validate a download request (source URI and destination path).
2. Implement one download using Java's HTTP client and stream data to disk.
3. Run several downloads with a bounded `ExecutorService` thread pool.
4. Track progress, completion, failure, and cancellation safely across threads.
5. Add practical features such as retry rules and resuming partial downloads.

## Project layout

- `src/main/java/com/smartdownloadmanager/` — application source
- `src/test/java/` — focused tests as features are added
- `pom.xml` — Maven build and Java release settings

The project has no third-party dependencies at this stage.

## Requirements

- JDK 17 or newer
- Apache Maven

## Build and run

```powershell
mvn compile
java -cp target/classes com.smartdownloadmanager.App
```
