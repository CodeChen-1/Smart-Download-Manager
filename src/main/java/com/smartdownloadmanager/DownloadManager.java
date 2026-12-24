package com.smartdownloadmanager;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

public class DownloadManager implements AutoCloseable {
    private record ActiveTask(Future<DownloadResult> future, Consumer<DownloadProgress> observer) {
    }

    private final FileDownloader downloader;
    private final ExecutorService executor;
    private final ConcurrentHashMap<DownloadRequest, DownloadProgress> progressByRequest = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<DownloadRequest, ActiveTask> activeFutures = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public DownloadManager(FileDownloader downloader, int maxConcurrentDownloads) {
        this.downloader = Objects.requireNonNull(downloader, "Downloader must not be null");
        if (maxConcurrentDownloads <= 0) {
            throw new IllegalArgumentException("Max concurrent downloads must be positive");
        }
        this.executor = Executors.newFixedThreadPool(maxConcurrentDownloads);
    }

    public List<DownloadResult> downloadAll(List<DownloadRequest> requests) {
        return downloadAll(requests, null);
    }

    public List<DownloadResult> downloadAll(
            List<DownloadRequest> requests,
            Consumer<DownloadProgress> progressObserver
    ) {
        if (closed.get()) {
            throw new IllegalStateException("DownloadManager is closed");
        }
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

        for (DownloadRequest request : requestList) {
            updateProgress(DownloadProgress.queued(request), progressObserver);
        }

        List<Future<DownloadResult>> futures = new ArrayList<>(requestList.size());
        for (DownloadRequest request : requestList) {
            FutureTask<DownloadResult> task = new FutureTask<>(() -> downloadOne(request, progressObserver)) {
                @Override
                protected void done() {
                    activeFutures.computeIfPresent(request, (k, existing) -> existing.future() == this ? null : existing);
                }
            };
            ActiveTask activeTask = new ActiveTask(task, progressObserver);
            activeFutures.put(request, activeTask);
            try {
                executor.execute(task);
            } catch (RejectedExecutionException e) {
                activeFutures.remove(request, activeTask);
                for (int j = 0; j < futures.size(); j++) {
                    cancel(requestList.get(j));
                }
                for (int j = futures.size(); j < requestList.size(); j++) {
                    markCancelledIfNotTerminal(requestList.get(j), progressObserver);
                }
                if (closed.get()) {
                    throw new IllegalStateException("DownloadManager is closed", e);
                }
                throw e;
            }
            futures.add(task);
        }

        List<DownloadResult> results = new ArrayList<>(requestList.size());
        for (int i = 0; i < futures.size(); i++) {
            DownloadRequest request = requestList.get(i);
            Future<DownloadResult> future = futures.get(i);
            try {
                results.add(future.get());
            } catch (CancellationException e) {
                markCancelledIfNotTerminal(request, progressObserver);
                results.add(DownloadResult.failure(request, e));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                for (int j = i; j < futures.size(); j++) {
                    DownloadRequest remaining = requestList.get(j);
                    cancel(remaining);
                    markCancelledIfNotTerminal(remaining, progressObserver);
                    results.add(DownloadResult.failure(remaining, e));
                }
                break;
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                results.add(DownloadResult.failure(request, cause));
            }
        }
        return List.copyOf(results);
    }

    public DownloadProgress getProgress(DownloadRequest request) {
        Objects.requireNonNull(request, "Download request must not be null");
        return progressByRequest.get(request);
    }

    public Map<DownloadRequest, DownloadProgress> getProgressSnapshot() {
        return Map.copyOf(progressByRequest);
    }

    public boolean cancel(DownloadRequest request) {
        Objects.requireNonNull(request, "Download request must not be null");
        ActiveTask activeTask = activeFutures.get(request);
        if (activeTask == null) {
            return false;
        }
        boolean cancelled = activeTask.future().cancel(true);
        if (cancelled) {
            activeFutures.remove(request, activeTask);
            markCancelledIfNotTerminal(request, activeTask.observer());
        }
        return cancelled;
    }

    public void cancelAll() {
        for (DownloadRequest request : activeFutures.keySet()) {
            cancel(request);
        }
    }

    private DownloadResult downloadOne(DownloadRequest request, Consumer<DownloadProgress> progressObserver) {
        long[] lastProgress = {0L, -1L};
        try {
            long bytes = downloader.download(request, (downloaded, total) -> {
                lastProgress[0] = downloaded;
                lastProgress[1] = total;
                updateProgress(DownloadProgress.running(request, downloaded, total), progressObserver);
            });
            updateProgress(DownloadProgress.completed(request, bytes), progressObserver);
            return DownloadResult.success(request, bytes);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            updateProgress(DownloadProgress.cancelled(request, lastProgress[0], lastProgress[1]), progressObserver);
            return DownloadResult.failure(request, e);
        } catch (Exception e) {
            updateProgress(DownloadProgress.failed(request, lastProgress[0], lastProgress[1], e), progressObserver);
            return DownloadResult.failure(request, e);
        }
    }

    private void markCancelledIfNotTerminal(DownloadRequest request, Consumer<DownloadProgress> progressObserver) {
        boolean[] updated = {false};
        DownloadProgress stored = progressByRequest.computeIfPresent(request, (key, current) -> {
            if (isTerminal(current.status())) {
                return current;
            }
            updated[0] = true;
            return DownloadProgress.cancelled(request, current.bytesDownloaded(), current.totalBytes());
        });
        if (updated[0] && progressObserver != null && stored != null) {
            progressObserver.accept(stored);
        }
    }

    private void updateProgress(DownloadProgress next, Consumer<DownloadProgress> observer) {
        DownloadProgress stored = progressByRequest.compute(next.request(), (key, current) -> {
            if (current != null
                    && current.status() == DownloadStatus.CANCELLED
                    && next.status() != DownloadStatus.QUEUED) {
                return current;
            }
            return next;
        });
        if (observer != null && stored == next) {
            observer.accept(stored);
        }
    }

    private static boolean isTerminal(DownloadStatus status) {
        return status == DownloadStatus.COMPLETED
                || status == DownloadStatus.FAILED
                || status == DownloadStatus.CANCELLED;
    }

    @Override
    public void close() {
        closed.set(true);
        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                for (Runnable pending : executor.shutdownNow()) {
                    if (pending instanceof Future<?> future) {
                        future.cancel(true);
                    }
                }
            }
        } catch (InterruptedException e) {
            for (Runnable pending : executor.shutdownNow()) {
                if (pending instanceof Future<?> future) {
                    future.cancel(true);
                }
            }
            Thread.currentThread().interrupt();
        }
    }
}
