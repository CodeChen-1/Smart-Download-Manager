package com.smartdownloadmanager;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class WebServer implements AutoCloseable {
    private record WebTask(String id, DownloadRequest request, AtomicReference<DownloadProgress> progress) {
    }

    private static final int MAX_BODY_BYTES = 64 * 1024;
    private static final String INDEX_RESOURCE = "/web/index.html";
    private static final String FALLBACK_HTML =
            "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"UTF-8\">"
                    + "<title>Smart Download Manager</title></head>"
                    + "<body><h1>Smart Download Manager</h1>"
                    + "<p>Web UI resource not found.</p></body></html>";

    private final Path downloadDir;
    private final HttpServer server;
    private final ExecutorService serverExecutor;
    private final DownloadManager manager;
    private final AtomicLong nextId = new AtomicLong(1);
    private final CopyOnWriteArrayList<String> taskOrder = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, WebTask> tasks = new ConcurrentHashMap<>();

    public WebServer(int port, Path downloadDir) throws IOException {
        this(port, downloadDir, RetryPolicy.defaultPolicy(), 3);
    }

    public WebServer(
            int port,
            Path downloadDir,
            RetryPolicy retryPolicy,
            int maxConcurrentDownloads
    ) throws IOException {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("Port must be between 0 and 65535: " + port);
        }
        Objects.requireNonNull(downloadDir, "Download directory must not be null");
        Objects.requireNonNull(retryPolicy, "Retry policy must not be null");
        if (maxConcurrentDownloads <= 0) {
            throw new IllegalArgumentException("Max concurrent downloads must be positive");
        }

        this.downloadDir = downloadDir.toAbsolutePath().normalize();
        Files.createDirectories(this.downloadDir);

        this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        this.serverExecutor = Executors.newFixedThreadPool(4);
        this.server.setExecutor(this.serverExecutor);
        this.manager = new DownloadManager(new FileDownloader(retryPolicy), maxConcurrentDownloads);

        this.server.createContext("/", this::handleRoot);
        this.server.createContext("/api/downloads", this::handleDownloadsApi);
    }

    public void start() {
        server.start();
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    public Path getDownloadDir() {
        return downloadDir;
    }

    @Override
    public void close() {
        server.stop(0);
        serverExecutor.shutdownNow();
        manager.cancelAll();
        manager.close();
    }

    private void handleRoot(HttpExchange exchange) throws IOException {
        try {
            String path = exchange.getRequestURI().getPath();
            if (!"/".equals(path)) {
                sendJson(exchange, 404, errorJson("Not found"));
                return;
            }
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                sendJson(exchange, 405, errorJson("Method not allowed"));
                return;
            }
            byte[] html = loadIndexHtml();
            exchange.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
            exchange.sendResponseHeaders(200, html.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(html);
            }
        } finally {
            exchange.close();
        }
    }

    private void handleDownloadsApi(HttpExchange exchange) throws IOException {
        try {
            String path = exchange.getRequestURI().getPath();
            String method = exchange.getRequestMethod().toUpperCase();

            if ("/api/downloads".equals(path)) {
                if ("GET".equals(method)) {
                    handleListDownloads(exchange);
                } else if ("POST".equals(method)) {
                    handleCreateDownload(exchange);
                } else {
                    exchange.getResponseHeaders().set("Allow", "GET, POST");
                    sendJson(exchange, 405, errorJson("Method not allowed"));
                }
                return;
            }

            if (path.startsWith("/api/downloads/")) {
                String remainder = path.substring("/api/downloads/".length());
                String[] parts = remainder.split("/", -1);
                if (parts.length == 2 && !parts[0].isEmpty()) {
                    String id = parts[0];
                    String action = parts[1];
                    if ("cancel".equals(action)) {
                        if (!"POST".equals(method)) {
                            exchange.getResponseHeaders().set("Allow", "POST");
                            sendJson(exchange, 405, errorJson("Method not allowed"));
                            return;
                        }
                        handleCancel(exchange, id);
                        return;
                    }
                    if ("resume".equals(action)) {
                        if (!"POST".equals(method)) {
                            exchange.getResponseHeaders().set("Allow", "POST");
                            sendJson(exchange, 405, errorJson("Method not allowed"));
                            return;
                        }
                        handleResume(exchange, id);
                        return;
                    }
                }
            }

            sendJson(exchange, 404, errorJson("Not found"));
        } finally {
            exchange.close();
        }
    }

    private void handleListDownloads(HttpExchange exchange) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append('[');
        boolean first = true;
        for (String id : taskOrder) {
            WebTask task = tasks.get(id);
            if (task == null) {
                continue;
            }
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append(taskToJson(task));
        }
        sb.append(']');
        sendJson(exchange, 200, sb.toString());
    }

    private void handleCreateDownload(HttpExchange exchange) throws IOException {
        byte[] bodyBytes;
        try {
            bodyBytes = readBodyLimited(exchange.getRequestBody(), MAX_BODY_BYTES);
        } catch (PayloadTooLargeException e) {
            sendJson(exchange, 413, errorJson("Request body exceeds 64 KB limit"));
            return;
        }

        String body = new String(bodyBytes, StandardCharsets.UTF_8);
        String contentType = exchange.getRequestHeaders().getFirst("Content-Type");

        Map<String, String> params;
        try {
            params = parseRequestBody(body, contentType);
        } catch (IllegalArgumentException e) {
            sendJson(exchange, 400, errorJson(e.getMessage()));
            return;
        }

        String rawUrl = params.get("url");
        if (rawUrl == null || rawUrl.isBlank()) {
            sendJson(exchange, 400, errorJson("URL must not be blank"));
            return;
        }

        URI source;
        try {
            source = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException e) {
            sendJson(exchange, 400, errorJson("Invalid URL: " + e.getMessage()));
            return;
        }

        String requestedFilename = params.get("filename");
        Path destination;
        try {
            destination = resolveSafeDestination(source, requestedFilename);
        } catch (IllegalArgumentException e) {
            sendJson(exchange, 400, errorJson(e.getMessage()));
            return;
        }

        DownloadRequest request;
        try {
            request = new DownloadRequest(source, destination);
        } catch (IllegalArgumentException e) {
            sendJson(exchange, 400, errorJson(e.getMessage()));
            return;
        }

        AtomicReference<DownloadProgress> taskProgress = new AtomicReference<>(DownloadProgress.queued(request));
        try {
            manager.submit(request, taskProgress::set);
        } catch (IllegalArgumentException e) {
            String message = e.getMessage() != null ? e.getMessage() : "Invalid download request";
            int status = message.contains("already has an active download") ? 409 : 400;
            sendJson(exchange, status, errorJson(message));
            return;
        } catch (IllegalStateException e) {
            sendJson(exchange, 503, errorJson(e.getMessage() != null ? e.getMessage() : "Service unavailable"));
            return;
        }

        String id = Long.toString(nextId.getAndIncrement());
        WebTask task = new WebTask(id, request, taskProgress);
        tasks.put(id, task);
        taskOrder.add(id);
        sendJson(exchange, 202, taskToJson(task));
    }

    private void handleCancel(HttpExchange exchange, String id) throws IOException {
        WebTask task = tasks.get(id);
        if (task == null) {
            sendJson(exchange, 404, errorJson("Download not found: " + id));
            return;
        }
        manager.cancel(task.request());
        sendJson(exchange, 200, taskToJson(task));
    }

    private void handleResume(HttpExchange exchange, String id) throws IOException {
        WebTask task = tasks.get(id);
        if (task == null) {
            sendJson(exchange, 404, errorJson("Download not found: " + id));
            return;
        }

        DownloadProgress progress = task.progress().get();
        if (progress == null
                || (progress.status() != DownloadStatus.CANCELLED && progress.status() != DownloadStatus.FAILED)) {
            sendJson(exchange, 409, errorJson("Only cancelled or failed downloads can be resumed"));
            return;
        }

        try {
            manager.submit(task.request(), task.progress()::set);
        } catch (IllegalArgumentException e) {
            sendJson(exchange, 409, errorJson(e.getMessage() != null ? e.getMessage() : "Download still active"));
            return;
        } catch (IllegalStateException e) {
            sendJson(exchange, 503, errorJson(e.getMessage() != null ? e.getMessage() : "Service unavailable"));
            return;
        }

        sendJson(exchange, 202, taskToJson(task));
    }

    private Path resolveSafeDestination(URI source, String requestedFilename) {
        String filename;
        if (requestedFilename == null || requestedFilename.isBlank()) {
            filename = deriveFilename(source);
        } else {
            filename = requestedFilename.trim();
        }

        validateSafeFilename(filename);

        Path resolved = downloadDir.resolve(filename).normalize();
        if (!resolved.startsWith(downloadDir) || resolved.equals(downloadDir)) {
            throw new IllegalArgumentException("Filename resolves outside download directory");
        }
        return resolved;
    }

    private static String deriveFilename(URI source) {
        String path = source.getPath();
        if (path == null || path.isBlank()) {
            return "download.bin";
        }
        int slash = path.lastIndexOf('/');
        String candidate = slash >= 0 ? path.substring(slash + 1) : path;
        if (candidate.isBlank() || ".".equals(candidate) || "..".equals(candidate)) {
            return "download.bin";
        }
        return candidate;
    }

    private static void validateSafeFilename(String filename) {
        if (filename.isBlank() || ".".equals(filename) || filename.contains("..")) {
            throw new IllegalArgumentException("Invalid filename: " + filename);
        }
        for (int i = 0; i < filename.length(); i++) {
            char c = filename.charAt(i);
            if (c == '/' || c == '\\' || c == ':' || c < 0x20 || c == 0x7F) {
                throw new IllegalArgumentException("Invalid filename: " + filename);
            }
        }
    }

    private String taskToJson(WebTask task) {
        String id = task.id();
        DownloadRequest request = task.request();
        DownloadProgress progress = task.progress().get();
        String status = progress != null ? progress.status().name() : DownloadStatus.QUEUED.name();
        long bytesDownloaded = progress != null ? progress.bytesDownloaded() : 0L;
        long totalBytes = progress != null ? progress.totalBytes() : -1L;
        int percent = progress != null ? progress.percentComplete() : -1;
        int retryAttempt = progress != null ? progress.retryAttempt() : 0;
        int maxRetries = progress != null ? progress.maxRetries() : 0;
        long retryDelayMillis = progress != null ? progress.retryDelayMillis() : 0L;
        String errorJsonValue = "null";
        if (progress != null && progress.error() != null) {
            Throwable err = progress.error();
            String msg = err.getMessage();
            errorJsonValue = jsonString(msg != null ? msg : err.getClass().getSimpleName());
        }

        Path destination = request.destination();
        String filename = destination.getFileName() != null ? destination.getFileName().toString() : "";

        return "{\"id\":" + jsonString(id)
                + ",\"url\":" + jsonString(request.source().toString())
                + ",\"filename\":" + jsonString(filename)
                + ",\"destination\":" + jsonString(destination.toString())
                + ",\"status\":" + jsonString(status)
                + ",\"bytesDownloaded\":" + bytesDownloaded
                + ",\"totalBytes\":" + totalBytes
                + ",\"percent\":" + percent
                + ",\"retryAttempt\":" + retryAttempt
                + ",\"maxRetries\":" + maxRetries
                + ",\"retryDelayMillis\":" + retryDelayMillis
                + ",\"error\":" + errorJsonValue
                + "}";
    }

    private static String errorJson(String message) {
        return "{\"error\":" + jsonString(message != null ? message : "Error") + "}";
    }

    private static String jsonString(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder(value.length() + 2);
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> sb.append("\\\\");
                case '"' -> sb.append("\\\"");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb.toString();
    }

    private static byte[] loadIndexHtml() throws IOException {
        try (InputStream in = WebServer.class.getResourceAsStream(INDEX_RESOURCE)) {
            if (in == null) {
                return FALLBACK_HTML.getBytes(StandardCharsets.UTF_8);
            }
            return in.readAllBytes();
        }
    }

    private static void sendJson(HttpExchange exchange, int statusCode, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static byte[] readBodyLimited(InputStream in, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[4096];
        int total = 0;
        int read;
        while ((read = in.read(buffer)) != -1) {
            total += read;
            if (total > maxBytes) {
                throw new PayloadTooLargeException();
            }
            out.write(buffer, 0, read);
        }
        return out.toByteArray();
    }

    private static Map<String, String> parseRequestBody(String body, String contentType) {
        String trimmed = body.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Request body must not be empty");
        }
        boolean isForm = contentType != null
                && contentType.toLowerCase().contains("application/x-www-form-urlencoded");
        if (isForm || !trimmed.startsWith("{")) {
            return parseFormUrlEncoded(trimmed);
        }
        return parseSimpleJsonObject(trimmed);
    }

    private static Map<String, String> parseFormUrlEncoded(String body) {
        Map<String, String> result = new HashMap<>();
        String[] pairs = body.split("&");
        for (String pair : pairs) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            String key;
            String value;
            if (eq < 0) {
                key = URLDecoder.decode(pair, StandardCharsets.UTF_8);
                value = "";
            } else {
                key = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                value = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            }
            result.put(key, value);
        }
        return result;
    }

    private static Map<String, String> parseSimpleJsonObject(String json) {
        JsonParser parser = new JsonParser(json);
        return parser.parseObject();
    }

    private static final class PayloadTooLargeException extends RuntimeException {
    }

    private static final class JsonParser {
        private final String input;
        private int pos;

        private JsonParser(String input) {
            this.input = input;
        }

        private Map<String, String> parseObject() {
            Map<String, String> map = new HashMap<>();
            skipWhitespace();
            expect('{');
            skipWhitespace();
            if (peek('}')) {
                pos++;
                skipWhitespace();
                ensureEnd();
                return map;
            }
            while (true) {
                skipWhitespace();
                String key = parseString();
                skipWhitespace();
                expect(':');
                skipWhitespace();
                String value;
                if (peek('"')) {
                    value = parseString();
                } else if (matchLiteral("null")) {
                    value = null;
                } else {
                    throw new IllegalArgumentException("Expected string or null value for field: " + key);
                }
                if (value != null) {
                    map.put(key, value);
                }
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else if (peek('}')) {
                    pos++;
                    break;
                } else {
                    throw new IllegalArgumentException("Invalid JSON object");
                }
            }
            skipWhitespace();
            ensureEnd();
            return map;
        }

        private String parseString() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (pos < input.length()) {
                char c = input.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= input.length()) {
                        throw new IllegalArgumentException("Unterminated escape sequence in JSON string");
                    }
                    char esc = input.charAt(pos++);
                    switch (esc) {
                        case '"' -> sb.append('"');
                        case '\\' -> sb.append('\\');
                        case '/' -> sb.append('/');
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > input.length()) {
                                throw new IllegalArgumentException("Invalid unicode escape in JSON string");
                            }
                            String hex = input.substring(pos, pos + 4);
                            pos += 4;
                            try {
                                sb.append((char) Integer.parseInt(hex, 16));
                            } catch (NumberFormatException e) {
                                throw new IllegalArgumentException("Invalid unicode escape in JSON string");
                            }
                        }
                        default -> throw new IllegalArgumentException("Invalid escape character in JSON string");
                    }
                } else if (c < 0x20) {
                    throw new IllegalArgumentException("Unescaped control character in JSON string");
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        private void skipWhitespace() {
            while (pos < input.length()) {
                char c = input.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        private boolean peek(char expected) {
            return pos < input.length() && input.charAt(pos) == expected;
        }

        private void expect(char expected) {
            if (!peek(expected)) {
                throw new IllegalArgumentException("Invalid JSON object");
            }
            pos++;
        }

        private boolean matchLiteral(String literal) {
            if (input.startsWith(literal, pos)) {
                pos += literal.length();
                return true;
            }
            return false;
        }

        private void ensureEnd() {
            if (pos != input.length()) {
                throw new IllegalArgumentException("Unexpected trailing characters in JSON body");
            }
        }
    }
}
