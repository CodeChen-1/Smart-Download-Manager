package com.smartdownloadmanager;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class DownloadManager implements AutoCloseable {
    private final FileDownloader downloader;
    private final ExecutorService executor;

    public DownloadManager(FileDownloader downloader, int maxConcurrentDownloads) {
        this.downloader = Objects.requireNonNull(downloader, "Downloader must not be null");
        if (maxConcurrentDownloads <= 0) {
            throw new IllegalArgumentException("Max concurrent downloads must be positive");
        }
        this.executor = Executors.newFixedThreadPool(maxConcurrentDownloads);
    }

    public List<DownloadResult> downloadAll(List<DownloadRequest> requests) {
        Objects.requireNonNull(requests, "Download requests must not be null");

        List<DownloadRequest> requestList = new ArrayList<>(requests.size());
        Set<Path> seenDestinations = new HashSet<>();
        for (DownloadRequest request : requests) {
            Objects.requireNonNull(request, "Download request must not be null");
            if (!seenDestinations.add(request.destination())) {
                throw new IllegalArgumentException("Duplicate destination path in batch: " + request.destination());
            }
            requestList.add(request);
        }

        if (requestList.isEmpty()) {
            return List.of();
        }

        List<Future<DownloadResult>> futures = new ArrayList<>(requestList.size());
        for (DownloadRequest request : requestList) {
            futures.add(executor.submit(() -> downloadOne(request)));
        }

        List<DownloadResult> results = new ArrayList<>(requestList.size());
        for (int i = 0; i < futures.size(); i++) {
            DownloadRequest request = requestList.get(i);
            Future<DownloadResult> future = futures.get(i);
            try {
                results.add(future.get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                for (int j = i; j < futures.size(); j++) {
                    futures.get(j).cancel(true);
                    results.add(DownloadResult.failure(requestList.get(j), e));
                }
                break;
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                results.add(DownloadResult.failure(request, cause));
            }
        }
        return List.copyOf(results);
    }

    private DownloadResult downloadOne(DownloadRequest request) {
        try {
            long bytes = downloader.download(request);
            return DownloadResult.success(request, bytes);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return DownloadResult.failure(request, e);
        } catch (Exception e) {
            return DownloadResult.failure(request, e);
        }
    }

    @Override
    public void close() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
