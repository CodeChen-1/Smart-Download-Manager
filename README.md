# Smart Download Manager

A Java learning project for building a command-line download manager while learning concurrency step by step.

## Current state

Milestones 1 through 5 are implemented with no third-party dependencies:

- **Request & batch validation** — validates source URIs and destination paths (`DownloadRequest`) and rejects duplicate destination paths within a batch.
- **Bounded concurrency** — runs downloads concurrently using a fixed-size `ExecutorService` thread pool (`DownloadManager`, up to 3 concurrent workers in the CLI).
- **Live progress & cancellation** — tracks `QUEUED`, `RUNNING`, `COMPLETED`, `FAILED`, and `CANCELLED` states safely across threads, prints progress updates, and cancels active downloads on `Ctrl+C` via a shutdown hook.
- **Resumable partial downloads** — stores `.part` and `.part.meta` files and resumes with `Range` / `If-Range`, validating strong `ETag` or `Last-Modified` validators and `Content-Range` responses before appending.
- **Exponential retry backoff** — retries transient I/O errors and HTTP `408`, `429`, and `5xx` responses using `RetryPolicy` (default: 3 retries, 250 ms initial delay, 2.0x backoff multiplier).
- **CLI retry override** — supports an optional leading `--retries <n>` flag (`0` disables retries).
- **Local offline Web UI** — built-in `127.0.0.1` `HttpServer` JSON API (`WebServer`) and zero-dependency dashboard (`src/main/resources/web/index.html`) launched with `--ui` for live progress bars, Cancel, and Resume controls.

## Learning path

1. Model and validate a download request (source URI and destination path).
2. Implement one download using Java's HTTP client and stream data to disk.
3. Run several downloads with a bounded `ExecutorService` thread pool.
4. Track progress, completion, failure, and cancellation safely across threads.
5. Add practical features such as retry rules and resuming partial downloads.

## Project layout

- `src/main/java/com/smartdownloadmanager/` — application source
- `src/main/resources/web/index.html` — self-contained offline Web UI dashboard
- `src/test/java/com/smartdownloadmanager/` — zero-dependency repeatable tests (`RetryPolicyTest`, `FileDownloaderResumeRetryTest`, `DownloadManagerAsyncTest`, `WebServerTest`, `AppCliTest`)
- `pom.xml` — Maven build and Java release settings

The project has no third-party dependencies at this stage.

## Requirements

- JDK 17 or newer
- Apache Maven (optional; `javac`/`java` commands are provided below)

## Build, run, and test

Compile main sources with `javac` (PowerShell-safe explicit file list) and copy the Web UI resource:

```powershell
javac -d target/classes `
  src/main/java/com/smartdownloadmanager/App.java `
  src/main/java/com/smartdownloadmanager/DownloadManager.java `
  src/main/java/com/smartdownloadmanager/DownloadProgress.java `
  src/main/java/com/smartdownloadmanager/DownloadRequest.java `
  src/main/java/com/smartdownloadmanager/DownloadResult.java `
  src/main/java/com/smartdownloadmanager/DownloadStatus.java `
  src/main/java/com/smartdownloadmanager/FileDownloader.java `
  src/main/java/com/smartdownloadmanager/RetryPolicy.java `
  src/main/java/com/smartdownloadmanager/WebServer.java
New-Item -ItemType Directory -Force -Path target/classes/web | Out-Null
Copy-Item -Force src/main/resources/web/index.html target/classes/web/index.html
```

Or compile with Maven:

```powershell
mvn compile
```

Launch the local offline Web UI:

```powershell
java -cp target/classes com.smartdownloadmanager.App --ui [--port 8080] [--dir ./downloads] [--retries 3]
```

Run the CLI (optionally overriding retry count with leading `--retries <n>`):

```powershell
java -cp target/classes com.smartdownloadmanager.App [--retries <n>] <url1> <destination1> [<url2> <destination2> ...]
```

Examples:

```powershell
java -cp target/classes com.smartdownloadmanager.App --ui --port 8080 --dir ./downloads --retries 3
java -cp target/classes com.smartdownloadmanager.App https://example.com/a.bin a.bin https://example.com/b.bin b.bin
java -cp target/classes com.smartdownloadmanager.App --retries 0 https://example.com/a.bin a.bin
```

Compile and run all zero-dependency tests:

```powershell
javac -cp target/classes -d target/test-classes `
  src/test/java/com/smartdownloadmanager/RetryPolicyTest.java `
  src/test/java/com/smartdownloadmanager/FileDownloaderResumeRetryTest.java `
  src/test/java/com/smartdownloadmanager/DownloadManagerAsyncTest.java `
  src/test/java/com/smartdownloadmanager/WebServerTest.java `
  src/test/java/com/smartdownloadmanager/AppCliTest.java
java -cp "target/classes;target/test-classes" com.smartdownloadmanager.RetryPolicyTest
java -cp "target/classes;target/test-classes" com.smartdownloadmanager.FileDownloaderResumeRetryTest
java -cp "target/classes;target/test-classes" com.smartdownloadmanager.DownloadManagerAsyncTest
java -cp "target/classes;target/test-classes" com.smartdownloadmanager.WebServerTest
java -cp "target/classes;target/test-classes" com.smartdownloadmanager.AppCliTest
```
