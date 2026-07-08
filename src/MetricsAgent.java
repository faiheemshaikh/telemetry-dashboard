import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Random;

/**
 * Simulates a service periodically reporting CPU, memory, and latency
 * metrics to the central TelemetryCollector. Occasionally spikes a
 * metric to demonstrate incident detection.
 */
public class MetricsAgent {
    public static void main(String[] args) throws Exception {
        String serviceName = args.length > 0 ? args[0] : "demo-service";
        String collectorUrl = args.length > 1 ? args[1] : "http://localhost:7070/ingest";
        int intervalMs = args.length > 2 ? Integer.parseInt(args[2]) : 2000;

        HttpClient client = HttpClient.newHttpClient();
        Random rnd = new Random();

        System.out.println("MetricsAgent for '" + serviceName + "' reporting to " + collectorUrl);

        while (true) {
            double cpu = 20 + rnd.nextDouble() * 40;       // normal: 20-60%
            double mem = 30 + rnd.nextDouble() * 40;       // normal: 30-70%
            double latency = 50 + rnd.nextDouble() * 150;  // normal: 50-200ms

            // ~15% chance to simulate a spike, to demonstrate incident detection
            if (rnd.nextDouble() < 0.15) {
                int which = rnd.nextInt(3);
                if (which == 0) cpu = 90 + rnd.nextDouble() * 10;
                else if (which == 1) mem = 90 + rnd.nextDouble() * 10;
                else latency = 550 + rnd.nextDouble() * 300;
            }

            String body = String.format("service=%s&cpu=%.2f&memory=%.2f&latency=%.2f",
                    serviceName, cpu, mem, latency);

            try {
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(collectorUrl))
                        .timeout(Duration.ofSeconds(2))
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build();
                client.send(req, HttpResponse.BodyHandlers.discarding());
            } catch (Exception e) {
                System.out.println("Failed to report metrics: " + e.getMessage());
            }

            Thread.sleep(intervalMs);
        }
    }
}
