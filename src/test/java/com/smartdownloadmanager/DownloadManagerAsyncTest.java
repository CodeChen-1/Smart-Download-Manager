package com.smartdownloadmanager;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

public class DownloadManagerAsyncTest {
    private static final String STRONG_ETAG = "\"async-test-v1\"";

    public static void main(String[] args) throws Exception {
        Path tempDir = Files.createTempDirectory("sdm-async-test-");
        ExecutorService serverExecutor = Executors.newCachedThreadPool();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(serverExecutor);

        byte[] fastPayload = createPayload(64 * 1024, 17);
        byte[] slowPayload = createPayload(128 * 1024, 42);
        CountDownLatch slowStarted = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        AtomicBoolean resumedWith206 = new AtomicBoolean(false);
        AtomicLong resumedStartOffset = new AtomicLong(-1L);

        server.createContext("/fast", exchange -> {
            byte[] body = fastPayload;
            exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });

        server.createContext("/slow-dup", exchange -> {
            slowStarted.countDown();
            try {
                releaseSlow.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
            exchange.sendResponseHeaders(200, fastPayload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(fastPayload);
            } catch (IOException ignored) {
            }
        });

        server.createContext("/resumable", exchange -> handleResumable(
                exchange,
                slowPayload,
                resumedWith206,
                resumedStartOffset
        ));

        server.start();
        int port = server.getAddress().getPort();
        String baseUrl = "http://127.0.0.1:" + port;

        try {
            testSubmitCompletesAsynchronously(baseUrl, tempDir, fastPayload);
            testDuplicateActiveDestinationRejected(baseUrl, tempDir, slowStarted, releaseSlow, fastPayload);
            testCancelAndResumeWith206(baseUrl, tempDir, slowPayload, resumedWith206, resumedStartOffset);
            testSubmitAfterCloseThrows(baseUrl, tempDir);
            System.out.println("DownloadManagerAsyncTest: ALL PASSED");
        } finally {
            releaseSlow.countDown();
            server.stop(0);
            serverExecutor.shutdownNow();
            deleteRecursively(tempDir);
        }
    }

    private static void testSubmitCompletesAsynchronously(String baseUrl, Path tempDir, byte[] expected) throws Exception {
        Path dest = tempDir.resolve("fast.bin");
        DownloadRequest req = new DownloadRequest(URI.create(baseUrl + "/fast"), dest);

        try (DownloadManager manager = new DownloadManager(new FileDownloader(), 2)) {
            Future<DownloadResult> future = manager.submit(req);
            DownloadResult result = future.get(10, TimeUnit.SECONDS);

            assertTrue(result.isSuccess(), "Expected fast submit to succeed");
            assertEquals(expected.length, result.bytesDownloaded(), "Unexpected downloaded byte count");
            assertTrue(Arrays.equals(expected, Files.readAllBytes(dest)), "Fast file bytes mismatch");

            DownloadProgress progress = manager.getProgress(req);
            assertTrue(progress != null, "Expected progress to be recorded");
            assertEquals(DownloadStatus.COMPLETED, progress.status(), "Expected COMPLETED status");
        }
    }

    private static void testDuplicateActiveDestinationRejected(
            String baseUrl,
            Path tempDir,
            CountDownLatch slowStarted,
            CountDownLatch releaseSlow,
            byte[] expected
    ) throws Exception {
        Path dest = tempDir.resolve("dup.bin");
        DownloadRequest req1 = new DownloadRequest(URI.create(baseUrl + "/slow-dup"), dest);
        DownloadRequest req2 = new DownloadRequest(URI.create(baseUrl + "/fast"), dest);

        try (DownloadManager manager = new DownloadManager(new FileDownloader(), 2)) {
            Future<DownloadResult> first = manager.submit(req1);
            assertTrue(slowStarted.await(5, TimeUnit.SECONDS), "First download never started");

            boolean rejected = false;
            try {
                manager.submit(req2);
            } catch (IllegalArgumentException e) {
                rejected = true;
            }
            assertTrue(rejected, "Expected IllegalArgumentException for duplicate active destination");

            releaseSlow.countDown();
            DownloadResult result = first.get(10, TimeUnit.SECONDS);
            assertTrue(result.isSuccess(), "Expected first download to complete after releasing latch");
            assertTrue(Arrays.equals(expected, Files.readAllBytes(dest)), "Duplicate test file bytes mismatch");
        }
    }

    private static void testCancelAndResumeWith206(
            String baseUrl,
            Path tempDir,
            byte[] expected,
            AtomicBoolean resumedWith206,
            AtomicLong resumedStartOffset
    ) throws Exception {
        Path dest = tempDir.resolve("resumable.bin");
        Path partFile = dest.resolveSibling(dest.getFileName() + ".part");
        Path metaFile = dest.resolveSibling(dest.getFileName() + ".part.meta");
        DownloadRequest req = new DownloadRequest(URI.create(baseUrl + "/resumable"), dest);

        try (DownloadManager manager = new DownloadManager(new FileDownloader(), 2)) {
            Future<DownloadResult> first = manager.submit(req);

            waitUntil(() -> {
                DownloadProgress progress = manager.getProgress(req);
                return progress != null
                        && progress.status() == DownloadStatus.RUNNING
                        && progress.bytesDownloaded() > 0;
            }, 5000, "Download did not enter RUNNING with bytesDownloaded > 0");

            assertTrue(manager.cancel(req), "Expected cancel(req) to return true");

            waitUntil(() -> {
                DownloadProgress progress = manager.getProgress(req);
                return progress != null && progress.status() == DownloadStatus.CANCELLED;
            }, 5000, "Download did not transition to CANCELLED");

            assertTrue(first.isCancelled(), "Expected cancelled future");
            assertTrue(Files.exists(partFile) && Files.size(partFile) > 0, "Expected non-empty .part file after cancel");
            assertTrue(Files.exists(metaFile), "Expected .part.meta file after cancel");

            Future<DownloadResult> resumed = null;
            long resumeDeadline = System.currentTimeMillis() + 5000;
            while (resumed == null) {
                try {
                    resumed = manager.submit(req);
                } catch (IllegalArgumentException e) {
                    if (System.currentTimeMillis() >= resumeDeadline) {
                        throw e;
                    }
                    Thread.sleep(15);
                }
            }
            DownloadResult result = resumed.get(15, TimeUnit.SECONDS);

            assertTrue(result.isSuccess(), "Expected resumed download to succeed: " + result.error());
            assertTrue(resumedWith206.get(), "Expected server to respond with 206 Partial Content on resume");
            assertTrue(resumedStartOffset.get() > 0, "Expected non-zero resume offset");
            assertEquals(expected.length, result.bytesDownloaded(), "Unexpected resumed total byte count");
            assertTrue(Arrays.equals(expected, Files.readAllBytes(dest)), "Resumed file bytes mismatch");
            assertEquals(DownloadStatus.COMPLETED, manager.getProgress(req).status(), "Expected COMPLETED after resume");
            assertTrue(Files.notExists(partFile), "Expected .part file removed after completion");
            assertTrue(Files.notExists(metaFile), "Expected .part.meta file removed after completion");
        }
    }

    private static void testSubmitAfterCloseThrows(String baseUrl, Path tempDir) {
        DownloadRequest req = new DownloadRequest(URI.create(baseUrl + "/fast"), tempDir.resolve("after-close.bin"));
        DownloadManager manager = new DownloadManager(new FileDownloader(), 1);
        manager.close();

        boolean threw = false;
        try {
            manager.submit(req);
        } catch (IllegalStateException e) {
            threw = true;
        }
        assertTrue(threw, "Expected IllegalStateException when calling submit after close");
    }

    private static void handleResumable(
            HttpExchange exchange,
            byte[] payload,
            AtomicBoolean resumedWith206,
            AtomicLong resumedStartOffset
    ) throws IOException {
        String rangeHeader = exchange.getRequestHeaders().getFirst("Range");
        String ifRangeHeader = exchange.getRequestHeaders().getFirst("If-Range");
        exchange.getResponseHeaders().set("ETag", STRONG_ETAG);
        exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");

        int start = 0;
        if (rangeHeader != null && rangeHeader.startsWith("bytes=") && STRONG_ETAG.equals(ifRangeHeader)) {
            String spec = rangeHeader.substring("bytes=".length());
            int dash = spec.indexOf('-');
            if (dash > 0) {
                start = Integer.parseInt(spec.substring(0, dash));
                if (start > 0 && start < payload.length) {
                    resumedWith206.set(true);
                    resumedStartOffset.set(start);
                    int remaining = payload.length - start;
                    exchange.getResponseHeaders().set(
                            "Content-Range",
                            "bytes " + start + "-" + (payload.length - 1) + "/" + payload.length
                    );
                    exchange.sendResponseHeaders(206, remaining);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(payload, start, remaining);
                    }
                    return;
                }
            }
        }

        exchange.sendResponseHeaders(200, payload.length);
        try (OutputStream out = exchange.getResponseBody()) {
            int offset = start;
            int chunkSize = 8192;
            while (offset < payload.length) {
                int toWrite = Math.min(chunkSize, payload.length - offset);
                out.write(payload, offset, toWrite);
                out.flush();
                offset += toWrite;
                Thread.sleep(60);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException ignored) {
        }
    }

    private static byte[] createPayload(int size, int seed) {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) {
            data[i] = (byte) ((i * 31 + seed) & 0xFF);
        }
        return data;
    }

    private static void waitUntil(BooleanSupplier condition, long timeoutMs, String message) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(15);
        }
        throw new AssertionError(message);
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (Files.notExists(root)) {
            return;
        }
        try (var stream = Files.walk(root)) {
            stream.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                }
            });
        }
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void assertEquals(long expected, long actual, String message) {
        if (expected != actual) {
            throw new AssertionError(message + " (expected=" + expected + ", actual=" + actual + ")");
        }
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (!java.util.Objects.equals(expected, actual)) {
            throw new AssertionError(message + " (expected=" + expected + ", actual=" + actual + ")");
        }
    }
}
