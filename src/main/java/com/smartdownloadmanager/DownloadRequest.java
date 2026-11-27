package com.smartdownloadmanager;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

public record DownloadRequest(URI source, Path destination) {

    public DownloadRequest {
        Objects.requireNonNull(source, "Source URI must not be null");
        Objects.requireNonNull(destination, "Destination path must not be null");

        String scheme = source.getScheme();
        if (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme)){
            throw new IllegalArgumentException("Only http and https URLs are supported, got: " + scheme);
        }

        String host = source.getHost();
        if (host == null || host.isBlank()){
            throw new IllegalArgumentException("Source URI must have a host");
        }

        destination = destination.toAbsolutePath().normalize();

        if (Files.isDirectory(destination)){
            throw new IllegalArgumentException("Destination must be a file path, not a directory: " + destination);
        }

    }

    public static DownloadRequest of(String url, String destinationPath) {
        if (url == null || url.isBlank()){
            throw new IllegalArgumentException("URL must not be blank");
        }
        if (destinationPath == null || destinationPath.isBlank()){
            throw new IllegalArgumentException("Destination path must not be blank");
        }
        return new DownloadRequest(URI.create(url.trim()),            
        Path.of(destinationPath.trim()));
    }
}
