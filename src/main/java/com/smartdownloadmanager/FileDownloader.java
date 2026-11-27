package com.smartdownloadmanager;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

public class FileDownloader {
    private final HttpClient httpClient;

    public FileDownloader() {
        this.httpClient = HttpClient.newBuilder()
        .followRedirects(HttpClient.Redirect.NORMAL)
        .connectTimeout(Duration.ofSeconds(15))
        .build();
    }

    public long download(DownloadRequest request) throws IOException, InterruptedException {
        Path parent = request.destination().getParent();
        if (parent != null){
            Files.createDirectories(parent);
        }

        HttpRequest httpRequest = HttpRequest.newBuilder(request.source())
        .GET()
        .build();

        HttpResponse<InputStream> response = httpClient.send(
        httpRequest,
        HttpResponse.BodyHandlers.ofInputStream()
        );

        int statusCode = response.statusCode()
        if (statusCode < 200 || statusCode >= 300){
            response.body().close();
            throw new IOException("Download failed with HTTP status " + statusCode);
        }

        long totalBytes = 0L;
        try (InputStream in = response.body();
            OutputStream out = Files.newOutputStream(request.destination())) {
            byte[] buffer = new byte[8192];
            int bytesRead;
            while ((bytesRead = in.read(buffer)) != -1) {
                out.write(buffer, 0, bytesRead);
                totalBytes += bytesRead;
            }
        }
        return totalBytes;
        return 0L;
    }
}
