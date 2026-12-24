package com.smartdownloadmanager;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

public class FileDownloaderResumeRetryTest {
    private static final RetryPolicy FAST_RETRY = new RetryPolicy(2, Duration.ofMillis(10), 1.0);

    public static void main(String[] args) throws Exception {
        Path tempDir = Files.createTempDirectory("sdm-resume-retry-test-");
        ExecutorService serverExecutor = Executors.newCachedThreadPool();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(serverExecutor);
        int port = server.getAddress().getPort();
        String baseUrl = "http://127.0.0.1:" + port;

        try {
            server.start();
            testTransient503Then200(server, baseUrl, tempDir);
            testPermanent404FailsImmediately(server, baseUrl, tempDir);
            testExhaustedRetriesKeepSidecarFiles(server, baseUrl, tempDir);
            testCancelThenResumeStrongEtag(server, baseUrl, tempDir);
            testChangedServerFileRestartsFromZero(server, baseUrl, tempDir);
            testWeakEtagDoesNotResume(server, baseUrl, tempDir);
            testMismatchedContentRangeRestartsFromZero(server, baseUrl, tempDir);
            testCancelThenResumeLastModified(server, baseUrl, tempDir);
            testHttp416RestartsWithoutRetry(server, baseUrl, tempDir);
            test206ValidatorMismatchRestartsWithoutRetry(server, baseUrl, tempDir);
            test206WithoutValidatorRestartsFromZero(server, baseUrl, tempDir);
            test206TruncatedAndSubRange(server, baseUrl, tempDir);
            testDuplicateDestinationRejected(baseUrl, tempDir);
            System.out.println("All FileDownloaderResumeRetryTest checks passed.");
        } finally {
            server.stop(0);
            serverExecutor.shutdownNow();
            deleteRecursively(tempDir);
        }
    }

    private static void testTransient503Then200(HttpServer server, String baseUrl, Path tempDir) throws Exception {
        byte[] payload = "retry-success-payload".getBytes(StandardCharsets.UTF_8);
        AtomicInteger attempts = new AtomicInteger(0);
        server.createContext("/retry-503", exchange -> {
            int attempt = attempts.incrementAndGet();
            if (attempt <= 2) {
                sendEmpty(exchange, 503);
            } else {
                sendBytes(exchange, 200, payload, "\"etag-503\"", null);
            }
        });

        FileDownloader downloader = new FileDownloader(FAST_RETRY);
        Path destination = tempDir.resolve("retry-503.bin");
        long bytes = downloader.download(DownloadRequest.of(baseUrl + "/retry-503", destination.toString()));

        assertEquals(3, attempts.get(), "Expected 3 attempts for two 503s followed by 200");
        assertEquals(payload.length, bytes, "Downloaded byte count mismatch");
        assertArrayEquals(payload, Files.readAllBytes(destination), "Downloaded content mismatch");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up");
        assertTrue(!Files.exists(metaFile(destination)), ".part.meta file should be cleaned up");
    }

    private static void testPermanent404FailsImmediately(HttpServer server, String baseUrl, Path tempDir) {
        AtomicInteger attempts = new AtomicInteger(0);
        server.createContext("/not-found", exchange -> {
            attempts.incrementAndGet();
            sendEmpty(exchange, 404);
        });

        FileDownloader downloader = new FileDownloader(FAST_RETRY);
        Path destination = tempDir.resolve("not-found.bin");
        boolean failed = false;
        try {
            downloader.download(DownloadRequest.of(baseUrl + "/not-found", destination.toString()));
        } catch (IOException e) {
            failed = true;
            assertTrue(e.getMessage().contains("404"), "Expected 404 in error message: " + e.getMessage());
        } catch (InterruptedException e) {
            throw new AssertionError("Unexpected interruption", e);
        }

        assertTrue(failed, "Expected IOException for HTTP 404");
        assertEquals(1, attempts.get(), "HTTP 404 must not be retried");
    }

    private static void testExhaustedRetriesKeepSidecarFiles(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] payload = makePayload(32_768, 11);
        AtomicInteger attempts = new AtomicInteger(0);
        server.createContext("/exhausted", exchange -> {
            int attempt = attempts.incrementAndGet();
            if (attempt == 1) {
                exchange.getResponseHeaders().set("ETag", "\"exhausted-v1\"");
                exchange.sendResponseHeaders(200, payload.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(payload, 0, 8_192);
                    out.flush();
                }
            } else {
                sendEmpty(exchange, 503);
            }
        });

        FileDownloader downloader = new FileDownloader(FAST_RETRY);
        Path destination = tempDir.resolve("exhausted.bin");
        boolean failed = false;
        try {
            downloader.download(DownloadRequest.of(baseUrl + "/exhausted", destination.toString()));
        } catch (IOException e) {
            failed = true;
        }

        assertTrue(failed, "Expected IOException after exhausting retries");
        assertEquals(3, attempts.get(), "Expected initial attempt plus 2 retries");
        assertTrue(Files.exists(partFile(destination)), ".part file must be kept when retries are exhausted");
        assertTrue(Files.size(partFile(destination)) > 0, ".part file must be non-empty");
        assertTrue(Files.exists(metaFile(destination)), ".part.meta file must be kept when retries are exhausted");
    }

    private static void testCancelThenResumeStrongEtag(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] payload = makePayload(32_768, 23);
        String etag = "\"strong-v1\"";
        List<String> rangeHeaders = new CopyOnWriteArrayList<>();
        List<String> ifRangeHeaders = new CopyOnWriteArrayList<>();

        server.createContext("/resume-etag", exchange -> {
            String range = exchange.getRequestHeaders().getFirst("Range");
            String ifRange = exchange.getRequestHeaders().getFirst("If-Range");
            rangeHeaders.add(range == null ? "" : range);
            ifRangeHeaders.add(ifRange == null ? "" : ifRange);

            if (range != null && etag.equals(ifRange)) {
                int start = parseRangeStart(range);
                byte[] slice = Arrays.copyOfRange(payload, start, payload.length);
                exchange.getResponseHeaders().set("ETag", etag);
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes " + start + "-" + (payload.length - 1) + "/" + payload.length);
                exchange.sendResponseHeaders(206, slice.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(slice);
                }
            } else {
                sendBytes(exchange, 200, payload, etag, null);
            }
        });

        FileDownloader downloader = new FileDownloader(FAST_RETRY);
        Path destination = tempDir.resolve("resume-etag.bin");
        DownloadRequest request = DownloadRequest.of(baseUrl + "/resume-etag", destination.toString());

        interruptOnFirstChunk(downloader, request);
        assertTrue(Files.exists(partFile(destination)), ".part file must exist after interrupt");
        long partialSize = Files.size(partFile(destination));
        assertTrue(partialSize > 0 && partialSize < payload.length,
                "Expected partial bytes between 0 and " + payload.length + ", got " + partialSize);
        assertTrue(Files.exists(metaFile(destination)), ".part.meta file must exist after interrupt");

        long total = downloader.download(request);
        assertEquals(payload.length, total, "Resumed download total bytes mismatch");
        assertArrayEquals(payload, Files.readAllBytes(destination), "Resumed payload mismatch");
        assertEquals("bytes=" + partialSize + "-", rangeHeaders.get(1), "Expected Range header on resume");
        assertEquals(etag, ifRangeHeaders.get(1), "Expected If-Range header on resume");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up after completion");
        assertTrue(!Files.exists(metaFile(destination)), ".part.meta file should be cleaned up after completion");
    }

    private static void testChangedServerFileRestartsFromZero(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] v1 = makePayload(32_768, 31);
        byte[] v2 = makePayload(24_576, 47);
        AtomicBoolean updated = new AtomicBoolean(false);
        List<String> ifRangeHeaders = new CopyOnWriteArrayList<>();

        server.createContext("/changed-file", exchange -> {
            String ifRange = exchange.getRequestHeaders().getFirst("If-Range");
            ifRangeHeaders.add(ifRange == null ? "" : ifRange);
            if (!updated.get()) {
                sendBytes(exchange, 200, v1, "\"v1\"", null);
            } else {
                sendBytes(exchange, 200, v2, "\"v2\"", null);
            }
        });

        FileDownloader downloader = new FileDownloader(FAST_RETRY);
        Path destination = tempDir.resolve("changed-file.bin");
        DownloadRequest request = DownloadRequest.of(baseUrl + "/changed-file", destination.toString());

        interruptOnFirstChunk(downloader, request);
        assertTrue(Files.exists(partFile(destination)), ".part file must exist after interrupt");

        updated.set(true);
        long total = downloader.download(request);

        assertEquals(v2.length, total, "Expected full v2 length after restart");
        assertEquals("\"v1\"", ifRangeHeaders.get(1), "Expected If-Range with v1 validator");
        assertArrayEquals(v2, Files.readAllBytes(destination), "Expected exact v2 payload");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up");
        assertTrue(!Files.exists(metaFile(destination)), ".part.meta file should be cleaned up");
    }

    private static void testWeakEtagDoesNotResume(HttpServer server, String baseUrl, Path tempDir) throws Exception {
        byte[] payload = makePayload(32_768, 53);
        List<String> rangeHeaders = new CopyOnWriteArrayList<>();

        server.createContext("/weak-etag", exchange -> {
            String range = exchange.getRequestHeaders().getFirst("Range");
            rangeHeaders.add(range == null ? "" : range);
            sendBytes(exchange, 200, payload, "W/\"weak\"", null);
        });

        FileDownloader downloader = new FileDownloader(FAST_RETRY);
        Path destination = tempDir.resolve("weak-etag.bin");
        DownloadRequest request = DownloadRequest.of(baseUrl + "/weak-etag", destination.toString());

        interruptOnFirstChunk(downloader, request);
        assertTrue(!Files.exists(metaFile(destination)), "Weak ETag must not produce .part.meta");

        long total = downloader.download(request);
        assertEquals(payload.length, total, "Weak ETag download length mismatch");
        assertEquals("", rangeHeaders.get(1), "Downloader must not send Range without strong validator");
        assertArrayEquals(payload, Files.readAllBytes(destination), "Weak ETag payload mismatch");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up");
    }

    private static void testMismatchedContentRangeRestartsFromZero(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] payload = makePayload(32_768, 61);
        String etag = "\"cr-v1\"";
        AtomicBoolean sentBad206 = new AtomicBoolean(false);
        AtomicInteger requestCount = new AtomicInteger(0);

        server.createContext("/bad-content-range", exchange -> {
            requestCount.incrementAndGet();
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range != null && sentBad206.compareAndSet(false, true)) {
                exchange.getResponseHeaders().set("ETag", etag);
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes 0-" + (payload.length - 1) + "/" + payload.length);
                exchange.sendResponseHeaders(206, payload.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(payload);
                }
            } else {
                sendBytes(exchange, 200, payload, etag, null);
            }
        });

        FileDownloader downloader = new FileDownloader(FAST_RETRY);
        Path destination = tempDir.resolve("bad-content-range.bin");
        DownloadRequest request = DownloadRequest.of(baseUrl + "/bad-content-range", destination.toString());

        interruptOnFirstChunk(downloader, request);
        long total = downloader.download(request);

        assertTrue(sentBad206.get(), "Expected server to send mismatched 206 once");
        assertEquals(3, requestCount.get(), "Expected initial partial, mismatched 206, and clean restart 200");
        assertEquals(payload.length, total, "Restarted download length mismatch");
        assertArrayEquals(payload, Files.readAllBytes(destination), "Restarted payload mismatch");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up");
        assertTrue(!Files.exists(metaFile(destination)), ".part.meta file should be cleaned up");
    }

    private static void testCancelThenResumeLastModified(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] payload = makePayload(32_768, 71);
        String lastModified = "Wed, 21 Oct 2015 07:28:00 GMT";
        List<String> rangeHeaders = new CopyOnWriteArrayList<>();
        List<String> ifRangeHeaders = new CopyOnWriteArrayList<>();

        server.createContext("/resume-lm", exchange -> {
            String range = exchange.getRequestHeaders().getFirst("Range");
            String ifRange = exchange.getRequestHeaders().getFirst("If-Range");
            rangeHeaders.add(range == null ? "" : range);
            ifRangeHeaders.add(ifRange == null ? "" : ifRange);

            if (range != null && lastModified.equals(ifRange)) {
                int start = parseRangeStart(range);
                byte[] slice = Arrays.copyOfRange(payload, start, payload.length);
                exchange.getResponseHeaders().set("Last-Modified", lastModified);
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes " + start + "-" + (payload.length - 1) + "/" + payload.length);
                exchange.sendResponseHeaders(206, slice.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(slice);
                }
            } else {
                sendBytes(exchange, 200, payload, null, lastModified);
            }
        });

        FileDownloader downloader = new FileDownloader(FAST_RETRY);
        Path destination = tempDir.resolve("resume-lm.bin");
        DownloadRequest request = DownloadRequest.of(baseUrl + "/resume-lm", destination.toString());

        interruptOnFirstChunk(downloader, request);
        long partialSize = Files.size(partFile(destination));
        assertTrue(partialSize > 0 && partialSize < payload.length, "Expected partial Last-Modified file");

        long total = downloader.download(request);
        assertEquals(payload.length, total, "Last-Modified resume length mismatch");
        assertEquals("bytes=" + partialSize + "-", rangeHeaders.get(1), "Expected Range header for Last-Modified");
        assertEquals(lastModified, ifRangeHeaders.get(1), "Expected If-Range header with Last-Modified");
        assertArrayEquals(payload, Files.readAllBytes(destination), "Last-Modified resumed payload mismatch");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up");
        assertTrue(!Files.exists(metaFile(destination)), ".part.meta file should be cleaned up");
    }

    private static void testHttp416RestartsWithoutRetry(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] payload = makePayload(32_768, 83);
        String etag = "\"r416-v1\"";
        AtomicBoolean sent416 = new AtomicBoolean(false);
        AtomicInteger requestCount = new AtomicInteger(0);

        server.createContext("/http-416", exchange -> {
            requestCount.incrementAndGet();
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range != null && sent416.compareAndSet(false, true)) {
                sendEmpty(exchange, 416);
            } else {
                sendBytes(exchange, 200, payload, etag, null);
            }
        });

        FileDownloader noRetryDownloader = new FileDownloader(RetryPolicy.noRetry());
        Path destination = tempDir.resolve("http-416.bin");
        DownloadRequest request = DownloadRequest.of(baseUrl + "/http-416", destination.toString());

        interruptOnFirstChunk(noRetryDownloader, request);
        assertTrue(Files.exists(partFile(destination)), ".part file must exist after interrupt");
        assertTrue(Files.exists(metaFile(destination)), ".part.meta file must exist after interrupt");

        long total = noRetryDownloader.download(request);
        assertTrue(sent416.get(), "Expected server to respond 416 once");
        assertEquals(3, requestCount.get(), "Expected initial partial, 416, and clean restart 200 without retry");
        assertEquals(payload.length, total, "Restarted 416 download length mismatch");
        assertArrayEquals(payload, Files.readAllBytes(destination), "Restarted 416 payload mismatch");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up");
        assertTrue(!Files.exists(metaFile(destination)), ".part.meta file should be cleaned up");
    }

    private static void test206ValidatorMismatchRestartsWithoutRetry(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] v1 = makePayload(32_768, 89);
        byte[] v2 = makePayload(20_480, 97);
        AtomicBoolean sentMismatched206 = new AtomicBoolean(false);
        AtomicInteger requestCount = new AtomicInteger(0);

        server.createContext("/mismatch-206", exchange -> {
            requestCount.incrementAndGet();
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range != null && sentMismatched206.compareAndSet(false, true)) {
                int start = parseRangeStart(range);
                byte[] slice = Arrays.copyOfRange(v2, Math.min(start, v2.length), v2.length);
                exchange.getResponseHeaders().set("ETag", "\"v2\"");
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes " + start + "-" + (start + slice.length - 1) + "/" + (start + slice.length));
                exchange.sendResponseHeaders(206, slice.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(slice);
                }
            } else if (!sentMismatched206.get()) {
                sendBytes(exchange, 200, v1, "\"v1\"", null);
            } else {
                sendBytes(exchange, 200, v2, "\"v2\"", null);
            }
        });

        FileDownloader noRetryDownloader = new FileDownloader(RetryPolicy.noRetry());
        Path destination = tempDir.resolve("mismatch-206.bin");
        DownloadRequest request = DownloadRequest.of(baseUrl + "/mismatch-206", destination.toString());

        interruptOnFirstChunk(noRetryDownloader, request);
        long total = noRetryDownloader.download(request);

        assertTrue(sentMismatched206.get(), "Expected server to respond with mismatched-validator 206 once");
        assertEquals(3, requestCount.get(), "Expected initial partial, mismatched 206, and clean restart 200");
        assertEquals(v2.length, total, "Expected full v2 length after validator mismatch restart");
        assertArrayEquals(v2, Files.readAllBytes(destination), "Expected exact v2 payload");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up");
        assertTrue(!Files.exists(metaFile(destination)), ".part.meta file should be cleaned up");
    }

    private static void test206TruncatedAndSubRange(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] payload = makePayload(32_768, 101);
        String etag = "\"sub-v1\"";

        AtomicBoolean sentTruncated = new AtomicBoolean(false);
        server.createContext("/truncated-206", exchange -> {
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range != null && sentTruncated.compareAndSet(false, true)) {
                int start = parseRangeStart(range);
                int announcedEnd = payload.length - 1;
                int actualLength = Math.min(4_096, announcedEnd - start + 1);
                exchange.getResponseHeaders().set("ETag", etag);
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes " + start + "-" + announcedEnd + "/" + payload.length);
                exchange.sendResponseHeaders(206, announcedEnd - start + 1);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(payload, start, actualLength);
                    out.flush();
                }
            } else {
                sendBytes(exchange, 200, payload, etag, null);
            }
        });

        FileDownloader noRetryDownloader = new FileDownloader(RetryPolicy.noRetry());
        Path truncatedDest = tempDir.resolve("truncated-206.bin");
        DownloadRequest truncatedReq = DownloadRequest.of(baseUrl + "/truncated-206", truncatedDest.toString());

        interruptOnFirstChunk(noRetryDownloader, truncatedReq);
        boolean truncatedFailed = false;
        try {
            noRetryDownloader.download(truncatedReq);
        } catch (IOException e) {
            truncatedFailed = true;
        }
        assertTrue(truncatedFailed, "Truncated 206 must throw IOException");
        assertTrue(Files.exists(partFile(truncatedDest)), ".part file must be kept on truncated 206");
        assertTrue(Files.exists(metaFile(truncatedDest)), ".part.meta file must be kept on truncated 206");

        AtomicInteger subRangeCalls = new AtomicInteger(0);
        server.createContext("/sub-range-206", exchange -> {
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range != null) {
                subRangeCalls.incrementAndGet();
                int start = parseRangeStart(range);
                int end = Math.min(start + 4_095, payload.length - 1);
                byte[] slice = Arrays.copyOfRange(payload, start, end + 1);
                exchange.getResponseHeaders().set("ETag", etag);
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes " + start + "-" + end + "/" + payload.length);
                exchange.sendResponseHeaders(206, slice.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(slice);
                }
            } else {
                sendBytes(exchange, 200, payload, etag, null);
            }
        });

        Path subDest = tempDir.resolve("sub-range-206.bin");
        DownloadRequest subReq = DownloadRequest.of(baseUrl + "/sub-range-206", subDest.toString());

        interruptOnFirstChunk(noRetryDownloader, subReq);
        long total = noRetryDownloader.download(subReq);

        assertTrue(subRangeCalls.get() > 1, "Expected multiple sub-range 206 calls, got " + subRangeCalls.get());
        assertEquals(payload.length, total, "Sub-range resumed download length mismatch");
        assertArrayEquals(payload, Files.readAllBytes(subDest), "Sub-range resumed payload mismatch");
        assertTrue(!Files.exists(partFile(subDest)), ".part file should be cleaned up");
        assertTrue(!Files.exists(metaFile(subDest)), ".part.meta file should be cleaned up");
    }

    private static void test206WithoutValidatorRestartsFromZero(HttpServer server, String baseUrl, Path tempDir)
            throws Exception {
        byte[] payload = makePayload(32_768, 97);
        String etag = "\"no-val-v1\"";
        AtomicBoolean sentNoValidator206 = new AtomicBoolean(false);
        AtomicInteger requestCount = new AtomicInteger(0);
        List<String> rangeHeaders = new CopyOnWriteArrayList<>();

        server.createContext("/no-validator-206", exchange -> {
            requestCount.incrementAndGet();
            String range = exchange.getRequestHeaders().getFirst("Range");
            rangeHeaders.add(range == null ? "" : range);
            if (range != null && sentNoValidator206.compareAndSet(false, true)) {
                int start = parseRangeStart(range);
                byte[] slice = Arrays.copyOfRange(payload, start, payload.length);
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes " + start + "-" + (payload.length - 1) + "/" + payload.length);
                exchange.sendResponseHeaders(206, slice.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(slice);
                }
            } else {
                sendBytes(exchange, 200, payload, etag, null);
            }
        });

        FileDownloader noRetryDownloader = new FileDownloader(RetryPolicy.noRetry());
        Path destination = tempDir.resolve("no-validator-206.bin");
        DownloadRequest request = DownloadRequest.of(baseUrl + "/no-validator-206", destination.toString());

        interruptOnFirstChunk(noRetryDownloader, request);
        long total = noRetryDownloader.download(request);

        assertTrue(sentNoValidator206.get(), "Expected server to send validatorless 206 once");
        assertEquals(3, requestCount.get(), "Expected initial partial, validatorless 206, and clean restart 200");
        assertEquals("", rangeHeaders.get(2), "Clean restart must not send Range header");
        assertEquals(payload.length, total, "Restarted download length mismatch");
        assertArrayEquals(payload, Files.readAllBytes(destination), "Restarted payload mismatch");
        assertTrue(!Files.exists(partFile(destination)), ".part file should be cleaned up");
        assertTrue(!Files.exists(metaFile(destination)), ".part.meta file should be cleaned up");
    }

    private static void testDuplicateDestinationRejected(String baseUrl, Path tempDir) {
        Path sharedDest = tempDir.resolve("duplicate.bin");
        DownloadRequest r1 = new DownloadRequest(URI.create(baseUrl + "/a"), sharedDest);
        DownloadRequest r2 = new DownloadRequest(URI.create(baseUrl + "/b"), sharedDest);

        boolean rejected = false;
        try (DownloadManager manager = new DownloadManager(new FileDownloader(FAST_RETRY), 2)) {
            manager.downloadAll(List.of(r1, r2));
        } catch (IllegalArgumentException e) {
            rejected = true;
        }
        assertTrue(rejected, "Expected IllegalArgumentException for duplicate destination paths");
    }

    private static void interruptOnFirstChunk(FileDownloader downloader, DownloadRequest request) {
        AtomicBoolean interruptedOnce = new AtomicBoolean(false);
        boolean threwInterrupted = false;
        try {
            downloader.download(request, (downloaded, total) -> {
                if (downloaded > 0L && interruptedOnce.compareAndSet(false, true)) {
                    Thread.currentThread().interrupt();
                }
            });
        } catch (InterruptedException e) {
            threwInterrupted = true;
        } catch (IOException e) {
            throw new AssertionError("Expected InterruptedException, got IOException: " + e.getMessage(), e);
        }
        assertTrue(threwInterrupted, "Expected InterruptedException when interrupting mid-download");
        assertTrue(!Thread.currentThread().isInterrupted(), "Interrupt flag should be cleared by InterruptedException");
    }

    private static Path partFile(Path destination) {
        return destination.resolveSibling(destination.getFileName() + ".part");
    }

    private static Path metaFile(Path destination) {
        return destination.resolveSibling(destination.getFileName() + ".part.meta");
    }

    private static int parseRangeStart(String rangeHeader) {
        String prefix = "bytes=";
        String spec = rangeHeader.substring(prefix.length());
        int dash = spec.indexOf('-');
        return Integer.parseInt(spec.substring(0, dash));
    }

    private static byte[] makePayload(int size, int seed) {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) {
            data[i] = (byte) ((i * 31 + seed) & 0xFF);
        }
        return data;
    }

    private static void sendEmpty(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
        exchange.close();
    }

    private static void sendBytes(HttpExchange exchange, int status, byte[] body, String etag, String lastModified)
            throws IOException {
        if (etag != null) {
            exchange.getResponseHeaders().set("ETag", etag);
        }
        if (lastModified != null) {
            exchange.getResponseHeaders().set("Last-Modified", lastModified);
        }
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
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

    private static void assertArrayEquals(byte[] expected, byte[] actual, String message) {
        if (!Arrays.equals(expected, actual)) {
            throw new AssertionError(message + " (expectedLen=" + expected.length + ", actualLen=" + actual.length + ")");
        }
    }
}
