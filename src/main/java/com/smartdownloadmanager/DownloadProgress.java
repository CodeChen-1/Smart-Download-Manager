package com.smartdownloadmanager;

import java.util.Objects;

public record DownloadProgress(
        DownloadRequest request,
        DownloadStatus status,
        long bytesDownloaded,
        long totalBytes,
        Throwable error,
        int retryAttempt,
        int maxRetries,
        long retryDelayMillis
) {
    public DownloadProgress(
            DownloadRequest request,
            DownloadStatus status,
            long bytesDownloaded,
            long totalBytes,
            Throwable error
    ) {
        this(request, status, bytesDownloaded, totalBytes, error, 0, 0, 0L);
    }

    public DownloadProgress {
        Objects.requireNonNull(request, "Download request must not be null");
        Objects.requireNonNull(status, "Download status must not be null");
        if (bytesDownloaded < 0) {
            throw new IllegalArgumentException("Bytes downloaded must not be negative");
        }
        if (totalBytes < -1) {
            throw new IllegalArgumentException("Total bytes must be -1 (unknown) or non-negative");
        }
        if (retryAttempt < 0) {
            throw new IllegalArgumentException("Retry attempt must not be negative");
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("Max retries must not be negative");
        }
        if (retryDelayMillis < 0) {
            throw new IllegalArgumentException("Retry delay must not be negative");
        }
    }

    public static DownloadProgress queued(DownloadRequest request) {
        return new DownloadProgress(request, DownloadStatus.QUEUED, 0L, -1L, null);
    }

    public static DownloadProgress running(DownloadRequest request, long bytesDownloaded, long totalBytes) {
        return new DownloadProgress(request, DownloadStatus.RUNNING, bytesDownloaded, totalBytes, null);
    }

    public static DownloadProgress retrying(
            DownloadRequest request,
            long bytesDownloaded,
            long totalBytes,
            int retryAttempt,
            int maxRetries,
            long retryDelayMillis,
            Throwable error
    ) {
        return new DownloadProgress(
                request,
                DownloadStatus.RETRYING,
                bytesDownloaded,
                totalBytes,
                error,
                retryAttempt,
                maxRetries,
                retryDelayMillis
        );
    }

    public static DownloadProgress completed(DownloadRequest request, long bytesDownloaded) {
        return new DownloadProgress(request, DownloadStatus.COMPLETED, bytesDownloaded, bytesDownloaded, null);
    }

    public static DownloadProgress failed(DownloadRequest request, long bytesDownloaded, long totalBytes, Throwable error) {
        Objects.requireNonNull(error, "Error must not be null for a failed download");
        return new DownloadProgress(request, DownloadStatus.FAILED, bytesDownloaded, totalBytes, error);
    }

    public static DownloadProgress cancelled(DownloadRequest request, long bytesDownloaded, long totalBytes) {
        return new DownloadProgress(request, DownloadStatus.CANCELLED, bytesDownloaded, totalBytes, null);
    }

    public int percentComplete() {
        if (totalBytes <= 0) {
            return -1;
        }
        if (bytesDownloaded >= totalBytes) {
            return 100;
        }
        return (int) (((double) bytesDownloaded / totalBytes) * 100.0);
    }
}
