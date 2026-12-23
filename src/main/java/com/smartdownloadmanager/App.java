package com.smartdownloadmanager;

import java.util.ArrayList;
import java.util.List;

public final class App {
    private static final int DEFAULT_MAX_CONCURRENT_DOWNLOADS = 3;

    private App() {
    }

    public static void main(String[] args) {
        if (args.length < 2 || args.length % 2 != 0) {
            System.err.println("Usage: java -cp target/classes com.smartdownloadmanager.App <url1> <destination1> [<url2> <destination2> ...]");
            return;
        }

        try {
            List<DownloadRequest> requests = new ArrayList<>(args.length / 2);
            for (int i = 0; i < args.length; i += 2) {
                requests.add(DownloadRequest.of(args[i], args[i + 1]));
            }

            int maxConcurrent = Math.min(requests.size(), DEFAULT_MAX_CONCURRENT_DOWNLOADS);
            try (DownloadManager manager = new DownloadManager(new FileDownloader(), maxConcurrent)) {
                System.out.println("Starting " + requests.size() + " download(s) with up to " + maxConcurrent + " concurrent worker(s)...");
                List<DownloadResult> results = manager.downloadAll(requests);

                int succeeded = 0;
                for (DownloadResult result : results) {
                    DownloadRequest req = result.request();
                    if (result.isSuccess()) {
                        succeeded++;
                        System.out.println("OK   " + req.source() + " -> " + req.destination() + " (" + result.bytesDownloaded() + " bytes)");
                    } else {
                        String message = result.error() != null ? result.error().getMessage() : "Unknown error";
                        System.err.println("FAIL " + req.source() + " -> " + req.destination() + " (" + message + ")");
                    }
                }
                System.out.println("Finished: " + succeeded + "/" + results.size() + " succeeded.");
            }
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid input: " + e.getMessage());
        }
    }
}
