package com.smartdownloadmanager;

public final class App {
    private App() {
    }

    public static void main(String[] args) {
        if (args.length != 2) {
            System.err.println("Usage: java -cp target/classes com.smartdownloadmanager.App <url> <destination-path>");
            return;
        }

        try {
            DownloadRequest request = DownloadRequest.of(args[0], args[1]);
            System.out.println("Validated request: " + request);
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid input: " + e.getMessage());
        }
    }
}
