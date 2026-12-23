package com.smartdownloadmanager;

import java.util.Objects;

public record DownloadResult(DownloadRequest request, long bytesDownloaded, Throwable error) {

    public DownloadResult {
        Objects.requireNonNull(request, "Download request must not be null");
        if (bytesDownloaded < 0) {
            throw new IllegalArgumentException("Bytes downloaded must not be negative");
        }
    }

    public static DownloadResult success(DownloadRequest request, long bytesDownloaded) {
        return new DownloadResult(request, bytesDownloaded, null);
    }

    public static DownloadResult failure(DownloadRequest request, Throwable error) {
        Objects.requireNonNull(error, "Error must not be null for a failed download");
        return new DownloadResult(request, 0L, error);
    }

    public boolean isSuccess() {
        return error == null;
    }
}
