package com.smartdownloadmanager;

import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

public final class AppCliTest {
    private AppCliTest() {
    }

    public static void main(String[] args) throws Exception {
        byte[] flakyPayload = "flaky-payload-after-retry".getBytes(StandardCharsets.UTF_8);
        byte[] okPayload = "ok-payload-concurrent".getBytes(StandardCharsets.UTF_8);
        AtomicInteger flakyAttempts = new AtomicInteger();
        AtomicInteger okAttempts = new AtomicInteger();
        AtomicInteger always503Attempts = new AtomicInteger();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService serverExecutor = Executors.newFixedThreadPool(4);
        server.setExecutor(serverExecutor);

        server.createContext("/flaky", exchange -> {
            int attempt = flakyAttempts.incrementAndGet();
            if (attempt == 1) {
                exchange.sendResponseHeaders(503, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, flakyPayload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(flakyPayload);
            }
        });

        server.createContext("/ok", exchange -> {
            okAttempts.incrementAndGet();
            exchange.sendResponseHeaders(200, okPayload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(okPayload);
            }
        });

        server.createContext("/always-503", exchange -> {
            always503Attempts.incrementAndGet();
            exchange.sendResponseHeaders(503, -1);
            exchange.close();
        });

        Path tempDir = Files.createTempDirectory("sdm-cli-test-");
        try {
            server.start();
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();

            // 1. Concurrent CLI download with retry on /flaky and immediate 200 on /ok
            Path flakyDest = tempDir.resolve("flaky.txt");
            Path okDest = tempDir.resolve("ok.txt");
            App.main(new String[]{
                    baseUrl + "/flaky", flakyDest.toString(),
                    baseUrl + "/ok", okDest.toString()
            });
            assertTrue(flakyAttempts.get() == 2, "Expected 2 attempts for /flaky, got " + flakyAttempts.get());
            assertTrue(okAttempts.get() == 1, "Expected 1 attempt for /ok, got " + okAttempts.get());
            assertTrue(Arrays.equals(flakyPayload, Files.readAllBytes(flakyDest)), "flaky.txt bytes mismatch");
            assertTrue(Arrays.equals(okPayload, Files.readAllBytes(okDest)), "ok.txt bytes mismatch");

            // 2. --retries 0 on /always-503 makes exactly 1 attempt and writes no destination file
            Path failDest = tempDir.resolve("fail.txt");
            App.main(new String[]{
                    "--retries", "0",
                    baseUrl + "/always-503", failDest.toString()
            });
            assertTrue(always503Attempts.get() == 1, "Expected 1 attempt for /always-503, got " + always503Attempts.get());
            assertTrue(!Files.exists(failDest), "fail.txt must not exist when download fails");

            // 3. Duplicate destination paths in one App.main run are rejected cleanly
            Path dupDest = tempDir.resolve("dup.txt");
            String dupErr = captureErr(() -> App.main(new String[]{
                    baseUrl + "/ok", dupDest.toString(),
                    baseUrl + "/flaky", dupDest.toString()
            }));
            assertTrue(dupErr.contains("Invalid input:"), "Expected Invalid input error for duplicate destination, got: " + dupErr);
            assertTrue(!Files.exists(dupDest), "dup.txt must not exist on duplicate destination rejection");

            // 4. Invalid --retries values are rejected cleanly
            String negErr = captureErr(() -> App.main(new String[]{
                    "--retries", "-1",
                    baseUrl + "/ok", tempDir.resolve("neg.txt").toString()
            }));
            assertTrue(negErr.contains("Invalid input:"), "Expected Invalid input error for --retries -1, got: " + negErr);

            String alphaErr = captureErr(() -> App.main(new String[]{
                    "--retries", "abc",
                    baseUrl + "/ok", tempDir.resolve("alpha.txt").toString()
            }));
            assertTrue(alphaErr.contains("Invalid input:"), "Expected Invalid input error for --retries abc, got: " + alphaErr);

            String missingErr = captureErr(() -> App.main(new String[]{"--retries"}));
            assertTrue(missingErr.contains("Invalid input:"), "Expected Invalid input error for missing --retries value, got: " + missingErr);

            System.out.println("PASS AppCliTest");
        } finally {
            server.stop(0);
            serverExecutor.shutdownNow();
            deleteDirectory(tempDir);
        }
    }

    private static String captureErr(Runnable action) {
        PrintStream originalErr = System.err;
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (PrintStream capture = new PrintStream(buffer, true, StandardCharsets.UTF_8)) {
            System.setErr(capture);
            action.run();
        } finally {
            System.setErr(originalErr);
        }
        return buffer.toString(StandardCharsets.UTF_8);
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void deleteDirectory(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }
}
