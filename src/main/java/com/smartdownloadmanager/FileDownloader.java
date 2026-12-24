package com.smartdownloadmanager;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Objects;

public class FileDownloader {
    private final HttpClient httpClient;

    @FunctionalInterface
    public interface ProgressListener {
        void onProgress(long bytesDownloaded, long totalBytes);
    }

    public FileDownloader() {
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
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException("Download cancelled");
        }

        Path parent = request.destination().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        HttpRequest httpRequest = HttpRequest.newBuilder(request.source())
                .GET()
                .build();

        HttpResponse<InputStream> response = httpClient.send(
                httpRequest,
                HttpResponse.BodyHandlers.ofInputStream()
        );

        int statusCode = response.statusCode();
        if (statusCode < 200 || statusCode >= 300) {
            try (InputStream ignored = response.body()) {
            }
            throw new IOException("Download failed with HTTP status " + statusCode);
        }

        long rawLength = response.headers().firstValueAsLong("Content-Length").orElse(-1L);
        long contentLength = rawLength >= 0 ? rawLength : -1L;
        if (listener != null) {
            listener.onProgress(0L, contentLength);
        }

        Path tempDir = parent != null ? parent : Path.of(".");
        Path tempFile = Files.createTempFile(tempDir, ".download-", ".part");
        boolean moved = false;

        try {
            long totalBytes = 0L;
            try (InputStream in = response.body();
                 OutputStream out = Files.newOutputStream(tempFile)) {
                byte[] buffer = new byte[8192];
                int bytesRead;
                while (true) {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new InterruptedException("Download cancelled");
                    }
                    bytesRead = in.read(buffer);
                    if (bytesRead == -1) {
                        break;
                    }
                    out.write(buffer, 0, bytesRead);
                    totalBytes += bytesRead;
                    if (listener != null) {
                        listener.onProgress(totalBytes, contentLength);
                    }
                    if (Thread.currentThread().isInterrupted()) {
                        throw new InterruptedException("Download cancelled");
                    }
                }
            } catch (IOException e) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("Download cancelled");
                }
                throw e;
            }
            Files.move(tempFile, request.destination(), StandardCopyOption.REPLACE_EXISTING);
            moved = true;
            return totalBytes;
        } finally {
            if (!moved) {
                try {
                    Files.deleteIfExists(tempFile);
                } catch (IOException ignored) {
                }
            }
        }
    }
}
