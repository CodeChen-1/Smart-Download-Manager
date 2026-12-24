package com.smartdownloadmanager;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

public final class App {
    private static final int DEFAULT_MAX_CONCURRENT_DOWNLOADS = 3;
    private static final int PROGRESS_STEP_PERCENT = 25;
    private static final int DEFAULT_UI_PORT = 8080;
    private static final String DEFAULT_UI_DIR = "downloads";

    private App() {
    }

    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            return;
        }

        if ("--ui".equals(args[0])) {
            runWebUi(args);
            return;
        }

        RetryPolicy retryPolicy = RetryPolicy.defaultPolicy();
        int startIndex = 0;
        if ("--retries".equals(args[0])) {
            if (args.length < 2) {
                System.err.println("Invalid input: Missing value for --retries");
                return;
            }
            int maxRetries;
            try {
                maxRetries = Integer.parseInt(args[1]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid input: --retries must be a non-negative integer: " + args[1]);
                return;
            }
            if (maxRetries < 0) {
                System.err.println("Invalid input: --retries must be non-negative: " + maxRetries);
                return;
            }
            retryPolicy = maxRetries == 0
                    ? RetryPolicy.noRetry()
                    : new RetryPolicy(maxRetries, retryPolicy.initialDelay(), retryPolicy.backoffMultiplier());
            startIndex = 2;
        }

        int remaining = args.length - startIndex;
        if (remaining < 2 || remaining % 2 != 0) {
            printUsage();
            return;
        }

        try {
            List<DownloadRequest> requests = new ArrayList<>(remaining / 2);
            for (int i = startIndex; i < args.length; i += 2) {
                requests.add(DownloadRequest.of(args[i], args[i + 1]));
            }

            int maxConcurrent = Math.min(requests.size(), DEFAULT_MAX_CONCURRENT_DOWNLOADS);
            ConcurrentHashMap<DownloadRequest, Integer> lastPrintedPercent = new ConcurrentHashMap<>();

            try (DownloadManager manager = new DownloadManager(new FileDownloader(retryPolicy), maxConcurrent)) {
                Thread shutdownHook = new Thread(manager::cancelAll);
                Runtime.getRuntime().addShutdownHook(shutdownHook);
                List<DownloadResult> results;
                try {
                    System.out.println("Starting " + requests.size() + " download(s) with up to " + maxConcurrent + " concurrent worker(s)...");
                    results = manager.downloadAll(requests, progress -> logProgress(progress, lastPrintedPercent));
                } finally {
                    try {
                        Runtime.getRuntime().removeShutdownHook(shutdownHook);
                    } catch (IllegalStateException ignored) {
                    }
                }

                int succeeded = 0;
                for (DownloadResult result : results) {
                    DownloadRequest req = result.request();
                    if (result.isSuccess()) {
                        succeeded++;
                        System.out.println("OK   " + req.source() + " -> " + req.destination() + " (" + result.bytesDownloaded() + " bytes)");
                    } else {
                        String message = result.error() != null ? result.error().getMessage() : "Unknown error";
                        System.err.println("FAIL " + req.source() + " -> " + req.destination() + " (" + message + ")");
                    }
                }
                System.out.println("Finished: " + succeeded + "/" + results.size() + " succeeded.");
            }
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid input: " + e.getMessage());
        }
    }

    private static void runWebUi(String[] args) {
        int port = DEFAULT_UI_PORT;
        Path downloadDir = Path.of(DEFAULT_UI_DIR);
        RetryPolicy retryPolicy = RetryPolicy.defaultPolicy();

        for (int i = 1; i < args.length; i++) {
            String flag = args[i];
            switch (flag) {
                case "--port" -> {
                    if (i + 1 >= args.length) {
                        System.err.println("Invalid input: Missing value for --port");
                        return;
                    }
                    String rawPort = args[++i];
                    try {
                        port = Integer.parseInt(rawPort);
                    } catch (NumberFormatException e) {
                        System.err.println("Invalid input: --port must be an integer between 0 and 65535: " + rawPort);
                        return;
                    }
                    if (port < 0 || port > 65535) {
                        System.err.println("Invalid input: --port must be between 0 and 65535: " + port);
                        return;
                    }
                }
                case "--dir" -> {
                    if (i + 1 >= args.length) {
                        System.err.println("Invalid input: Missing value for --dir");
                        return;
                    }
                    String rawDir = args[++i];
                    if (rawDir.isBlank()) {
                        System.err.println("Invalid input: --dir must not be blank");
                        return;
                    }
                    downloadDir = Path.of(rawDir);
                }
                case "--retries" -> {
                    if (i + 1 >= args.length) {
                        System.err.println("Invalid input: Missing value for --retries");
                        return;
                    }
                    String rawRetries = args[++i];
                    int maxRetries;
                    try {
                        maxRetries = Integer.parseInt(rawRetries);
                    } catch (NumberFormatException e) {
                        System.err.println("Invalid input: --retries must be a non-negative integer: " + rawRetries);
                        return;
                    }
                    if (maxRetries < 0) {
                        System.err.println("Invalid input: --retries must be non-negative: " + maxRetries);
                        return;
                    }
                    retryPolicy = maxRetries == 0
                            ? RetryPolicy.noRetry()
                            : new RetryPolicy(maxRetries, retryPolicy.initialDelay(), retryPolicy.backoffMultiplier());
                }
                default -> {
                    System.err.println("Invalid input: Unknown flag: " + flag);
                    return;
                }
            }
        }

        CountDownLatch stopLatch = new CountDownLatch(1);
        try (WebServer server = new WebServer(port, downloadDir, retryPolicy, DEFAULT_MAX_CONCURRENT_DOWNLOADS)) {
            Thread shutdownHook = new Thread(stopLatch::countDown);
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            try {
                server.start();
                System.out.println("Smart Download Manager Web UI running at http://127.0.0.1:" + server.getPort());
                System.out.println("Saving downloads to: " + server.getDownloadDir());
                System.out.println("Press Ctrl+C to stop.");
                stopLatch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException ignored) {
                }
            }
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid input: " + e.getMessage());
        } catch (IOException e) {
            System.err.println("Failed to start Web UI: " + e.getMessage());
        }
    }

    private static void printUsage() {
        System.err.println("Usage:");
        System.err.println("  CLI:    java -cp target/classes com.smartdownloadmanager.App [--retries <n>] <url1> <destination1> [<url2> <destination2> ...]");
        System.err.println("  Web UI: java -cp target/classes com.smartdownloadmanager.App --ui [--port <n>] [--dir <path>] [--retries <n>]");
    }

    private static void logProgress(
            DownloadProgress progress,
            ConcurrentHashMap<DownloadRequest, Integer> lastPrintedPercent
    ) {
        String name = String.valueOf(progress.request().destination().getFileName());
        switch (progress.status()) {
            case QUEUED -> System.out.println("[QUEUED]    " + name);
            case RUNNING -> {
                int percent = progress.percentComplete();
                if (percent >= 0) {
                    boolean[] shouldPrint = {false};
                    lastPrintedPercent.compute(progress.request(), (req, prev) -> {
                        if (prev == null || percent >= prev + PROGRESS_STEP_PERCENT) {
                            if (percent > 0) {
                                shouldPrint[0] = true;
                                return percent;
                            }
                            return 0;
                        }
                        return prev;
                    });
                    if (shouldPrint[0]) {
                        System.out.println("[RUNNING]   " + name + " " + percent + "% (" + progress.bytesDownloaded() + "/" + progress.totalBytes() + " bytes)");
                    }
                } else if (progress.bytesDownloaded() > 0 && lastPrintedPercent.putIfAbsent(progress.request(), -1) == null) {
                    System.out.println("[RUNNING]   " + name + " downloading (" + progress.bytesDownloaded() + " bytes so far)");
                }
            }
            case RETRYING -> System.err.println(
                    "[RETRYING]  " + name + " (attempt " + progress.retryAttempt()
                            + "/" + progress.maxRetries() + " in " + progress.retryDelayMillis() + " ms)"
            );
            case COMPLETED -> System.out.println("[COMPLETED] " + name + " (" + progress.bytesDownloaded() + " bytes)");
            case FAILED -> {
                String message = progress.error() != null ? progress.error().getMessage() : "Unknown error";
                System.err.println("[FAILED]    " + name + " (" + message + ")");
            }
            case CANCELLED -> System.err.println("[CANCELLED] " + name);
        }
    }
}
