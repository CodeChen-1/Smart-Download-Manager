package com.smartdownloadmanager;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public class WebServerTest {
    private static final String SLOW_ETAG = "\"slow-v1\"";

    public static void main(String[] args) throws Exception {
        byte[] fastData = buildData(64 * 1024);
        byte[] slowData = buildData(256 * 1024);

        Path tempDownloadDir = Files.createTempDirectory("sdm-web-test-");
        ExecutorService fixtureExecutor = Executors.newFixedThreadPool(4);
        HttpServer fixtureServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fixtureServer.setExecutor(fixtureExecutor);

        fixtureServer.createContext("/fast.bin", exchange -> serveBytes(exchange, fastData, "\"fast-v1\"", false));
        fixtureServer.createContext("/slow.bin", exchange -> serveBytes(exchange, slowData, SLOW_ETAG, true));

        RetryPolicy fastRetry = new RetryPolicy(2, Duration.ofMillis(20), 1.5);
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        try {
            fixtureServer.start();
            int fixturePort = fixtureServer.getAddress().getPort();
            String fixtureBase = "http://127.0.0.1:" + fixturePort;

            try (WebServer webServer = new WebServer(0, tempDownloadDir, fastRetry, 2)) {
                webServer.start();
                String apiBase = "http://127.0.0.1:" + webServer.getPort();

                testRootPage(client, apiBase);
                testValidDownload(client, apiBase, fixtureBase + "/fast.bin", tempDownloadDir, fastData);
                testCancelAndResume(client, apiBase, fixtureBase + "/slow.bin", tempDownloadDir, slowData);
                testRedownloadingSameFilePreservesOldTaskProgress(client, apiBase, fixtureBase + "/slow.bin", slowData);
                testPathTraversalRejected(client, apiBase, fixtureBase + "/fast.bin", tempDownloadDir);
                testInvalidUrlAndErrors(client, apiBase);
            }
            testRetryingStateExposed(client, fixtureServer, fixtureBase, tempDownloadDir, fastData);

            System.out.println("WebServerTest passed");
        } finally {
            fixtureServer.stop(0);
            fixtureExecutor.shutdownNow();
            deleteRecursively(tempDownloadDir);
        }
    }

    private static void testRootPage(HttpClient client, String apiBase) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(apiBase + "/")).GET().build();
        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, resp.statusCode(), "GET / status");
        String contentType = resp.headers().firstValue("Content-Type").orElse("");
        assertTrue(contentType.contains("text/html"), "GET / Content-Type should be text/html, got: " + contentType);
        assertTrue(resp.body().contains("Smart Download Manager"), "GET / body should contain Smart Download Manager");
    }

    private static void testValidDownload(
            HttpClient client,
            String apiBase,
            String fileUrl,
            Path downloadDir,
            byte[] expected
    ) throws Exception {
        String payload = "{\"url\":\"" + fileUrl + "\",\"filename\":\"fast.bin\"}";
        HttpResponse<String> createResp = postJson(client, apiBase + "/api/downloads", payload);
        assertEquals(202, createResp.statusCode(), "POST /api/downloads status");
        String id = extractJsonString(createResp.body(), "id");
        assertTrue(id != null && !id.isEmpty(), "Expected non-empty id in response: " + createResp.body());

        String finalTask = pollTask(client, apiBase, id, task -> "COMPLETED".equals(extractJsonString(task, "status")), 10_000);
        assertTrue(finalTask != null, "Download " + id + " did not reach COMPLETED");

        Path downloadedFile = downloadDir.resolve("fast.bin");
        assertTrue(Files.isRegularFile(downloadedFile), "Expected downloaded file at " + downloadedFile);
        byte[] actual = Files.readAllBytes(downloadedFile);
        assertTrue(Arrays.equals(expected, actual), "Downloaded bytes mismatch for fast.bin");
    }

    private static void testCancelAndResume(
            HttpClient client,
            String apiBase,
            String fileUrl,
            Path downloadDir,
            byte[] expected
    ) throws Exception {
        String payload = "{\"url\":\"" + fileUrl + "\",\"filename\":\"slow.bin\"}";
        HttpResponse<String> createResp = postJson(client, apiBase + "/api/downloads", payload);
        assertEquals(202, createResp.statusCode(), "POST /api/downloads slow status");
        String id = extractJsonString(createResp.body(), "id");
        assertTrue(id != null && !id.isEmpty(), "Expected non-empty id for slow download");

        String runningTask = pollTask(client, apiBase, id, task -> {
            String status = extractJsonString(task, "status");
            long bytes = extractJsonLong(task, "bytesDownloaded");
            return "RUNNING".equals(status) && bytes > 0L;
        }, 10_000);
        assertTrue(runningTask != null, "Slow download did not reach RUNNING with bytesDownloaded > 0");

        HttpResponse<String> cancelResp = postJson(client, apiBase + "/api/downloads/" + id + "/cancel", "");
        assertEquals(200, cancelResp.statusCode(), "POST cancel status");

        String cancelledTask = pollTask(client, apiBase, id,
                task -> "CANCELLED".equals(extractJsonString(task, "status")), 10_000);
        assertTrue(cancelledTask != null, "Slow download did not reach CANCELLED");

        HttpResponse<String> resumeResp = null;
        long resumeDeadline = System.currentTimeMillis() + 5_000;
        while (System.currentTimeMillis() < resumeDeadline) {
            resumeResp = postJson(client, apiBase + "/api/downloads/" + id + "/resume", "");
            if (resumeResp.statusCode() != 409) {
                break;
            }
            Thread.sleep(25);
        }
        assertTrue(resumeResp != null, "Resume response was null");
        assertEquals(202, resumeResp.statusCode(), "POST resume status, body=" + resumeResp.body());

        String completedTask = pollTask(client, apiBase, id,
                task -> "COMPLETED".equals(extractJsonString(task, "status")), 15_000);
        assertTrue(completedTask != null, "Resumed download did not reach COMPLETED");

        Path downloadedFile = downloadDir.resolve("slow.bin");
        assertTrue(Files.isRegularFile(downloadedFile), "Expected resumed file at " + downloadedFile);
        byte[] actual = Files.readAllBytes(downloadedFile);
        assertTrue(Arrays.equals(expected, actual), "Resumed file bytes mismatch for slow.bin");
    }

    private static void testRedownloadingSameFilePreservesOldTaskProgress(
            HttpClient client,
            String apiBase,
            String fileUrl,
            byte[] expected
    ) throws Exception {
        String payload = "{\"url\":\"" + fileUrl + "\",\"filename\":\"repeat.bin\"}";
        HttpResponse<String> firstResp = postJson(client, apiBase + "/api/downloads", payload);
        assertEquals(202, firstResp.statusCode(), "First repeat.bin POST status");
        String firstId = extractJsonString(firstResp.body(), "id");

        String firstDone = pollTask(client, apiBase, firstId,
                task -> "COMPLETED".equals(extractJsonString(task, "status")), 15_000);
        assertTrue(firstDone != null, "First repeat.bin download did not complete");

        HttpResponse<String> secondResp = postJson(client, apiBase + "/api/downloads", payload);
        assertEquals(202, secondResp.statusCode(), "Second repeat.bin POST status");
        String secondId = extractJsonString(secondResp.body(), "id");
        assertTrue(!firstId.equals(secondId), "Expected distinct task id for second download");

        HttpResponse<String> cancelResp = postJson(client, apiBase + "/api/downloads/" + secondId + "/cancel", "");
        assertEquals(200, cancelResp.statusCode(), "Cancel second repeat.bin status");
        String secondCancelled = pollTask(client, apiBase, secondId,
                task -> "CANCELLED".equals(extractJsonString(task, "status")), 10_000);
        assertTrue(secondCancelled != null, "Second repeat.bin download did not reach CANCELLED");

        String firstAfter = pollTask(client, apiBase, firstId, task -> true, 2_000);
        assertTrue(firstAfter != null, "First task disappeared from /api/downloads");
        assertTrue("COMPLETED".equals(extractJsonString(firstAfter, "status")),
                "First task status was overwritten: " + firstAfter);
        assertEquals(100, (int) extractJsonLong(firstAfter, "percent"),
                "First task percent was overwritten: " + firstAfter);
        assertTrue(extractJsonLong(firstAfter, "bytesDownloaded") == expected.length,
                "First task bytesDownloaded was overwritten: " + firstAfter);
    }

    private static void testPathTraversalRejected(
            HttpClient client,
            String apiBase,
            String fileUrl,
            Path downloadDir
    ) throws Exception {
        String[] badNames = {"../evil.txt", "sub/evil.txt", "..\\evil.txt"};
        for (String bad : badNames) {
            String escaped = bad.replace("\\", "\\\\");
            String payload = "{\"url\":\"" + fileUrl + "\",\"filename\":\"" + escaped + "\"}";
            HttpResponse<String> resp = postJson(client, apiBase + "/api/downloads", payload);
            assertEquals(400, resp.statusCode(), "Expected 400 for filename: " + bad);
        }
        assertTrue(!Files.exists(downloadDir.getParent().resolve("evil.txt")), "evil.txt escaped downloadDir");
        assertTrue(!Files.exists(downloadDir.resolve("sub").resolve("evil.txt")), "sub/evil.txt should not exist");
    }

    private static void testInvalidUrlAndErrors(HttpClient client, String apiBase) throws Exception {
        HttpResponse<String> badUrl = postJson(client, apiBase + "/api/downloads", "{\"url\":\"ftp://example.com/a\"}");
        assertEquals(400, badUrl.statusCode(), "Expected 400 for ftp URL");

        HttpResponse<String> missingCancel = postJson(client, apiBase + "/api/downloads/9999/cancel", "");
        assertEquals(404, missingCancel.statusCode(), "Expected 404 for unknown cancel id");

        HttpResponse<String> missingResume = postJson(client, apiBase + "/api/downloads/9999/resume", "");
        assertEquals(404, missingResume.statusCode(), "Expected 404 for unknown resume id");

        HttpRequest deleteReq = HttpRequest.newBuilder(URI.create(apiBase + "/api/downloads")).DELETE().build();
        HttpResponse<String> deleteResp = client.send(deleteReq, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(405, deleteResp.statusCode(), "Expected 405 for DELETE /api/downloads");
    }

    private static void testRetryingStateExposed(
            HttpClient client,
            HttpServer fixtureServer,
            String fixtureBase,
            Path downloadDir,
            byte[] expected
    ) throws Exception {
        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        fixtureServer.createContext("/flaky.bin", exchange -> {
            if (attempts.incrementAndGet() == 1) {
                exchange.sendResponseHeaders(503, -1);
                exchange.close();
                return;
            }
            serveBytes(exchange, expected, "\"flaky-v1\"", false);
        });

        RetryPolicy visibleRetry = new RetryPolicy(2, Duration.ofMillis(300), 2.0);
        try (WebServer webServer = new WebServer(0, downloadDir, visibleRetry, 2)) {
            webServer.start();
            String apiBase = "http://127.0.0.1:" + webServer.getPort();
            String payload = "{\"url\":\"" + fixtureBase + "/flaky.bin\",\"filename\":\"flaky.bin\"}";
            HttpResponse<String> createResp = postJson(client, apiBase + "/api/downloads", payload);
            assertEquals(202, createResp.statusCode(), "POST /api/downloads flaky status");
            String id = extractJsonString(createResp.body(), "id");

            String retryingTask = pollTask(client, apiBase, id, task ->
                    "RETRYING".equals(extractJsonString(task, "status"))
                            && extractJsonLong(task, "retryAttempt") == 1L
                            && extractJsonLong(task, "retryDelayMillis") >= 300L,
                    5_000
            );
            assertTrue(retryingTask != null, "Expected RETRYING state with retryAttempt=1 and retryDelayMillis>=300");

            String completedTask = pollTask(client, apiBase, id,
                    task -> "COMPLETED".equals(extractJsonString(task, "status")), 10_000);
            assertTrue(completedTask != null, "Expected flaky download to complete after retry");
        }
    }

    private static void serveBytes(HttpExchange exchange, byte[] data, String etag, boolean slow) throws IOException {
        try {
            String rangeHeader = exchange.getRequestHeaders().getFirst("Range");
            int start = 0;
            boolean partial = false;
            if (rangeHeader != null && rangeHeader.startsWith("bytes=")) {
                String spec = rangeHeader.substring("bytes=".length()).trim();
                int dash = spec.indexOf('-');
                if (dash > 0) {
                    start = Integer.parseInt(spec.substring(0, dash));
                    if (start < 0 || start >= data.length) {
                        exchange.sendResponseHeaders(416, -1);
                        return;
                    }
                    partial = true;
                }
            }

            int length = data.length - start;
            exchange.getResponseHeaders().set("ETag", etag);
            exchange.getResponseHeaders().set("Accept-Ranges", "bytes");
            if (partial) {
                exchange.getResponseHeaders().set("Content-Range",
                        "bytes " + start + "-" + (data.length - 1) + "/" + data.length);
                exchange.sendResponseHeaders(206, length);
            } else {
                exchange.sendResponseHeaders(200, length);
            }

            try (OutputStream out = exchange.getResponseBody()) {
                int chunkSize = slow ? 4096 : 16384;
                int offset = start;
                while (offset < data.length) {
                    int count = Math.min(chunkSize, data.length - offset);
                    out.write(data, offset, count);
                    out.flush();
                    offset += count;
                    if (slow && offset < data.length) {
                        Thread.sleep(15);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (IOException ignored) {
                // Client disconnected during cancel.
            }
        } finally {
            exchange.close();
        }
    }

    private static HttpResponse<String> postJson(HttpClient client, String url, String json) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    @FunctionalInterface
    private interface TaskPredicate {
        boolean test(String taskJson);
    }

    private static String pollTask(
            HttpClient client,
            String apiBase,
            String id,
            TaskPredicate predicate,
            long timeoutMillis
    ) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        HttpRequest getReq = HttpRequest.newBuilder(URI.create(apiBase + "/api/downloads")).GET().build();
        while (System.currentTimeMillis() < deadline) {
            HttpResponse<String> resp = client.send(getReq, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertEquals(200, resp.statusCode(), "GET /api/downloads status");
            String task = findTaskObjectById(resp.body(), id);
            if (task != null && predicate.test(task)) {
                return task;
            }
            Thread.sleep(25);
        }
        return null;
    }

    private static String findTaskObjectById(String arrayJson, String id) {
        String marker = "\"id\":\"" + id + "\"";
        int idx = arrayJson.indexOf(marker);
        if (idx < 0) {
            return null;
        }
        int start = arrayJson.lastIndexOf('{', idx);
        int end = arrayJson.indexOf('}', idx);
        if (start < 0 || end < 0) {
            return null;
        }
        return arrayJson.substring(start, end + 1);
    }

    private static String extractJsonString(String json, String field) {
        Pattern pattern = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*\"([^\"]*)\"");
        Matcher matcher = pattern.matcher(json);
        return matcher.find() ? matcher.group(1) : null;
    }

    private static long extractJsonLong(String json, String field) {
        Pattern pattern = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*(-?\\d+)");
        Matcher matcher = pattern.matcher(json);
        return matcher.find() ? Long.parseLong(matcher.group(1)) : -1L;
    }

    private static byte[] buildData(int size) {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) {
            data[i] = (byte) (i * 31 + 17);
        }
        return data;
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }

    private static void assertEquals(int expected, int actual, String message) {
        if (expected != actual) {
            throw new AssertionError(message + ": expected " + expected + " but got " + actual);
        }
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
