package com.smartdownloadmanager;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class FileDownloader {
    private static final String META_URL_KEY = "url";
    private static final String META_VALIDATOR_KEY = "validator";
    private static final String META_TOTAL_BYTES_KEY = "totalBytes";
    private static final Pattern CONTENT_RANGE_PATTERN = Pattern.compile("^bytes (\\d+)-(\\d+)/(\\*|\\d+)$");

    private final HttpClient httpClient;
    private final RetryPolicy retryPolicy;

    private record ResumeState(long existingBytes, String validator, long totalBytes) {
    }

    private record ContentRange(long start, long end, long total) {
    }

    @FunctionalInterface
    public interface ProgressListener {
        void onProgress(long bytesDownloaded, long totalBytes);

        default void onRetry(int attempt, int maxRetries, Duration delay, Throwable cause) {
        }
    }

    public FileDownloader() {
        this(RetryPolicy.defaultPolicy());
    }

    public FileDownloader(RetryPolicy retryPolicy) {
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "Retry policy must not be null");
        this.httpClient = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NORMAL)
                .connectTimeout(Duration.ofSeconds(15))
                .build();
    }

    public long download(DownloadRequest request) throws IOException, InterruptedException {
        return download(request, null);
    }

    public long download(DownloadRequest request, ProgressListener listener) throws IOException, InterruptedException {
        Objects.requireNonNull(request, "Download request must not be null");
        if (Thread.interrupted()) {
            throw new InterruptedException("Download cancelled");
        }

        Path destination = request.destination();
        Path parent = destination.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        Path partFile = destination.resolveSibling(destination.getFileName() + ".part");
        Path metaFile = destination.resolveSibling(destination.getFileName() + ".part.meta");
        String url = request.source().toString();

        int retryAttempt = 0;
        boolean restartedFromZero = false;

        while (true) {
            if (Thread.interrupted()) {
                throw new InterruptedException("Download cancelled");
            }

            ResumeState resumeState = restartedFromZero ? null : loadResumeState(partFile, metaFile, url);
            HttpRequest.Builder requestBuilder = HttpRequest.newBuilder(request.source()).GET();
            if (resumeState != null) {
                requestBuilder.header("Range", "bytes=" + resumeState.existingBytes() + "-");
                requestBuilder.header("If-Range", resumeState.validator());
            }

            HttpResponse<InputStream> response;
            try {
                response = httpClient.send(requestBuilder.build(), HttpResponse.BodyHandlers.ofInputStream());
            } catch (InterruptedException e) {
                throw e;
            } catch (IOException e) {
                if (Thread.interrupted()) {
                    throw new InterruptedException("Download cancelled");
                }
                if (retryAttempt >= retryPolicy.maxRetries()) {
                    throw e;
                }
                retryAttempt++;
                Duration delay = retryPolicy.delayForAttempt(retryAttempt);
                if (listener != null) {
                    listener.onRetry(retryAttempt, retryPolicy.maxRetries(), delay, e);
                }
                sleepBeforeRetry(delay);
                continue;
            }

            int statusCode = response.statusCode();
            if (statusCode == 206 && resumeState != null) {
                long downloaded = 0L;
                ContentRange contentRange = null;
                boolean invalidPartial = false;
                try (InputStream in = response.body()) {
                    contentRange = parseAndValidateContentRange(response, resumeState.existingBytes());
                    if (contentRange == null || !matchesValidator(response, resumeState.validator())) {
                        invalidPartial = true;
                    } else {
                        long contentLength = parseContentLength(response);
                        long totalBytes;
                        if (contentRange.total() >= 0L) {
                            totalBytes = contentRange.total();
                        } else if (contentLength >= 0L) {
                            totalBytes = resumeState.existingBytes() + contentLength;
                        } else {
                            totalBytes = -1L;
                        }
                        if (listener != null) {
                            listener.onProgress(resumeState.existingBytes(), totalBytes);
                        }
                        try (OutputStream out = Files.newOutputStream(
                                partFile,
                                StandardOpenOption.WRITE,
                                StandardOpenOption.APPEND
                        )) {
                            downloaded = copyStream(in, out, resumeState.existingBytes(), totalBytes, listener);
                        }
                        long expectedEndExclusive = contentRange.end() + 1;
                        if (downloaded != expectedEndExclusive) {
                            throw new IOException("Truncated 206 Partial Content response: expected "
                                    + expectedEndExclusive + " bytes, got " + downloaded);
                        }
                    }
                } catch (InterruptedException e) {
                    throw e;
                } catch (IOException e) {
                    if (Thread.interrupted()) {
                        throw new InterruptedException("Download cancelled");
                    }
                    if (retryAttempt >= retryPolicy.maxRetries()) {
                        throw e;
                    }
                    retryAttempt++;
                    Duration delay = retryPolicy.delayForAttempt(retryAttempt);
                    if (listener != null) {
                        listener.onRetry(retryAttempt, retryPolicy.maxRetries(), delay, e);
                    }
                    sleepBeforeRetry(delay);
                    continue;
                }

                if (invalidPartial) {
                    deleteQuietly(partFile);
                    deleteQuietly(metaFile);
                    if (restartedFromZero) {
                        throw new IOException("Invalid 206 Partial Content response after restart");
                    }
                    restartedFromZero = true;
                    continue;
                }

                if (contentRange.total() >= 0L && contentRange.end() + 1 < contentRange.total()) {
                    restartedFromZero = false;
                    continue;
                }

                Files.move(partFile, destination, StandardCopyOption.REPLACE_EXISTING);
                Files.deleteIfExists(metaFile);
                return downloaded;
            }

            if (statusCode == 200) {
                long contentLength = parseContentLength(response);
                String validator = extractValidator(response);
                long downloaded;
                try (InputStream in = response.body()) {
                    deleteQuietly(metaFile);
                    try (OutputStream out = Files.newOutputStream(
                            partFile,
                            StandardOpenOption.CREATE,
                            StandardOpenOption.WRITE,
                            StandardOpenOption.TRUNCATE_EXISTING
                    )) {
                        if (validator != null) {
                            saveMetadata(metaFile, url, validator, contentLength);
                        }
                        restartedFromZero = false;
                        if (listener != null) {
                            listener.onProgress(0L, contentLength);
                        }
                        downloaded = copyStream(in, out, 0L, contentLength, listener);
                    }
                    if (contentLength >= 0L && downloaded != contentLength) {
                        throw new IOException("Truncated 200 OK response: expected "
                                + contentLength + " bytes, got " + downloaded);
                    }
                } catch (InterruptedException e) {
                    throw e;
                } catch (IOException e) {
                    if (Thread.interrupted()) {
                        throw new InterruptedException("Download cancelled");
                    }
                    if (retryAttempt >= retryPolicy.maxRetries()) {
                        throw e;
                    }
                    retryAttempt++;
                    Duration delay = retryPolicy.delayForAttempt(retryAttempt);
                    if (listener != null) {
                        listener.onRetry(retryAttempt, retryPolicy.maxRetries(), delay, e);
                    }
                    sleepBeforeRetry(delay);
                    continue;
                }

                Files.move(partFile, destination, StandardCopyOption.REPLACE_EXISTING);
                Files.deleteIfExists(metaFile);
                return downloaded;
            }

            if (statusCode == 416 && resumeState != null) {
                try (InputStream ignored = response.body()) {
                } catch (IOException ignored) {
                }
                deleteQuietly(partFile);
                deleteQuietly(metaFile);
                if (restartedFromZero) {
                    throw new IOException("Download failed with HTTP status 416");
                }
                restartedFromZero = true;
                continue;
            }

            try (InputStream ignored = response.body()) {
            } catch (IOException ignored) {
            }

            if (retryPolicy.isRetryableStatus(statusCode)) {
                if (retryAttempt >= retryPolicy.maxRetries()) {
                    throw new IOException("Download failed with HTTP status " + statusCode);
                }
                retryAttempt++;
                Duration delay = retryPolicy.delayForAttempt(retryAttempt);
                if (listener != null) {
                    listener.onRetry(
                            retryAttempt,
                            retryPolicy.maxRetries(),
                            delay,
                            new IOException("Download failed with HTTP status " + statusCode)
                    );
                }
                sleepBeforeRetry(delay);
                continue;
            }

            throw new IOException("Download failed with HTTP status " + statusCode);
        }
    }

    private long copyStream(
            InputStream in,
            OutputStream out,
            long initialBytes,
            long totalBytes,
            ProgressListener listener
    ) throws IOException, InterruptedException {
        long downloaded = initialBytes;
        byte[] buffer = new byte[8192];
        while (true) {
            if (Thread.interrupted()) {
                throw new InterruptedException("Download cancelled");
            }
            int bytesRead = in.read(buffer);
            if (bytesRead == -1) {
                break;
            }
            out.write(buffer, 0, bytesRead);
            downloaded += bytesRead;
            if (listener != null) {
                listener.onProgress(downloaded, totalBytes);
            }
            if (Thread.interrupted()) {
                throw new InterruptedException("Download cancelled");
            }
        }
        return downloaded;
    }

    private void sleepBeforeRetry(Duration delay) throws InterruptedException {
        long millis = delay.toMillis();
        if (millis > 0L) {
            Thread.sleep(millis);
        } else if (Thread.interrupted()) {
            throw new InterruptedException("Download cancelled");
        }
    }

    private static ResumeState loadResumeState(Path partFile, Path metaFile, String expectedUrl) {
        if (!Files.isRegularFile(partFile) || !Files.isRegularFile(metaFile)) {
            return null;
        }
        long existingBytes;
        try {
            existingBytes = Files.size(partFile);
        } catch (IOException e) {
            return null;
        }
        if (existingBytes <= 0L) {
            return null;
        }

        Properties properties = new Properties();
        try (BufferedReader reader = Files.newBufferedReader(metaFile, StandardCharsets.UTF_8)) {
            properties.load(reader);
        } catch (IOException | IllegalArgumentException e) {
            return null;
        }

        String savedUrl = properties.getProperty(META_URL_KEY);
        String savedValidator = properties.getProperty(META_VALIDATOR_KEY);
        if (!expectedUrl.equals(savedUrl) || savedValidator == null || savedValidator.isBlank()) {
            return null;
        }
        String trimmedValidator = savedValidator.trim();
        if (trimmedValidator.startsWith("W/") || trimmedValidator.startsWith("w/")) {
            return null;
        }

        long totalBytes = parseLongOrDefault(properties.getProperty(META_TOTAL_BYTES_KEY), -1L);
        return new ResumeState(existingBytes, trimmedValidator, totalBytes);
    }

    private static void saveMetadata(Path metaFile, String url, String validator, long totalBytes) throws IOException {
        Properties properties = new Properties();
        properties.setProperty(META_URL_KEY, url);
        properties.setProperty(META_VALIDATOR_KEY, validator);
        properties.setProperty(META_TOTAL_BYTES_KEY, Long.toString(totalBytes));
        try (BufferedWriter writer = Files.newBufferedWriter(metaFile, StandardCharsets.UTF_8)) {
            properties.store(writer, null);
        }
    }

    private static String extractValidator(HttpResponse<?> response) {
        Optional<String> etag = response.headers().firstValue("ETag");
        if (etag.isPresent()) {
            String trimmed = etag.get().trim();
            if (!trimmed.isEmpty() && !trimmed.startsWith("W/") && !trimmed.startsWith("w/")) {
                return trimmed;
            }
        }
        Optional<String> lastModified = response.headers().firstValue("Last-Modified");
        if (lastModified.isPresent()) {
            String trimmed = lastModified.get().trim();
            if (!trimmed.isEmpty()) {
                return trimmed;
            }
        }
        return null;
    }

    private static boolean matchesValidator(HttpResponse<?> response, String savedValidator) {
        String responseValidator = extractValidator(response);
        return responseValidator != null && savedValidator.equals(responseValidator);
    }

    private static ContentRange parseAndValidateContentRange(HttpResponse<?> response, long expectedStart) {
        Optional<String> header = response.headers().firstValue("Content-Range");
        if (header.isEmpty()) {
            return null;
        }
        Matcher matcher = CONTENT_RANGE_PATTERN.matcher(header.get().trim());
        if (!matcher.matches()) {
            return null;
        }
        long start;
        long end;
        long total = -1L;
        try {
            start = Long.parseLong(matcher.group(1));
            end = Long.parseLong(matcher.group(2));
            String totalGroup = matcher.group(3);
            if (!"*".equals(totalGroup)) {
                total = Long.parseLong(totalGroup);
            }
        } catch (NumberFormatException e) {
            return null;
        }
        if (start != expectedStart || end < expectedStart) {
            return null;
        }
        if (total != -1L && total <= end) {
            return null;
        }
        return new ContentRange(start, end, total);
    }

    private static long parseContentLength(HttpResponse<?> response) {
        Optional<String> header = response.headers().firstValue("Content-Length");
        if (header.isEmpty()) {
            return -1L;
        }
        long value = parseLongOrDefault(header.get().trim(), -1L);
        return value >= 0L ? value : -1L;
    }

    private static long parseLongOrDefault(String value, long defaultValue) {
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
        }
    }
}
