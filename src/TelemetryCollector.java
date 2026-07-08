import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Central telemetry collector. Services POST metrics to /ingest.
 * A background thread evaluates thresholds, raises incidents when a
 * service is unhealthy, and auto-resolves them when it recovers.
 *
 * Concepts demonstrated: telemetry ingestion, health evaluation,
 * incident lifecycle (raise -> active -> resolve), operational dashboard.
 */
public class TelemetryCollector {

    record Reading(double cpu, double memory, double latencyMs, long timestamp) {}

    static final double CPU_THRESHOLD = 85.0;
    static final double MEM_THRESHOLD = 85.0;
    static final double LATENCY_THRESHOLD_MS = 500.0;

    static class Incident {
        final int id;
        final String service;
        final String reason;
        final long startedAt;
        volatile long resolvedAt = -1;

        Incident(int id, String service, String reason, long startedAt) {
            this.id = id;
            this.service = service;
            this.reason = reason;
            this.startedAt = startedAt;
        }

        boolean isActive() {
            return resolvedAt < 0;
        }
    }

    private final Map<String, Deque<Reading>> history = new ConcurrentHashMap<>();
    private final Map<String, Incident> activeIncidents = new ConcurrentHashMap<>(); // service -> open incident
    private final List<Incident> allIncidents = new CopyOnWriteArrayList<>();
    private final AtomicInteger incidentIdSeq = new AtomicInteger(1);
    private static final int HISTORY_LIMIT = 20;

    public void start(int port) throws IOException {
        ScheduledExecutorService evaluator = Executors.newSingleThreadScheduledExecutor();
        evaluator.scheduleAtFixedRate(this::evaluateHealth, 2, 2, TimeUnit.SECONDS);

        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/ingest", this::handleIngest);
        server.createContext("/status", this::handleStatus);
        server.createContext("/incidents", this::handleIncidents);
        server.createContext("/", this::handleDashboard);
        server.setExecutor(Executors.newFixedThreadPool(8));
        server.start();
        System.out.println("TelemetryCollector listening on port " + port);
    }

    // --- ingestion ---

    private void handleIngest(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            respond(exchange, 405, "text/plain", "Use POST");
            return;
        }
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        Map<String, String> form = parseForm(body);
        try {
            String service = form.get("service");
            double cpu = Double.parseDouble(form.get("cpu"));
            double mem = Double.parseDouble(form.get("memory"));
            double latency = Double.parseDouble(form.get("latency"));
            Reading r = new Reading(cpu, mem, latency, System.currentTimeMillis());

            history.computeIfAbsent(service, k -> new ArrayDeque<>());
            Deque<Reading> dq = history.get(service);
            synchronized (dq) {
                dq.addLast(r);
                if (dq.size() > HISTORY_LIMIT) dq.removeFirst();
            }
            respond(exchange, 200, "text/plain", "ok");
        } catch (Exception e) {
            respond(exchange, 400, "text/plain", "bad payload");
        }
    }

    private Map<String, String> parseForm(String body) {
        Map<String, String> map = new ConcurrentHashMap<>();
        for (String pair : body.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2) {
                map.put(urlDecode(kv[0]), urlDecode(kv[1]));
            }
        }
        return map;
    }

    private String urlDecode(String s) {
        return URLDecoder.decode(s, StandardCharsets.UTF_8);
    }

    // --- health evaluation / incident lifecycle ---

    private void evaluateHealth() {
        for (Map.Entry<String, Deque<Reading>> entry : history.entrySet()) {
            String service = entry.getKey();
            Reading latest;
            synchronized (entry.getValue()) {
                latest = entry.getValue().peekLast();
            }
            if (latest == null) continue;

            String breachReason = null;
            if (latest.cpu() > CPU_THRESHOLD) breachReason = "CPU " + latest.cpu() + "% > " + CPU_THRESHOLD + "%";
            else if (latest.memory() > MEM_THRESHOLD) breachReason = "Memory " + latest.memory() + "% > " + MEM_THRESHOLD + "%";
            else if (latest.latencyMs() > LATENCY_THRESHOLD_MS) breachReason = "Latency " + latest.latencyMs() + "ms > " + LATENCY_THRESHOLD_MS + "ms";

            Incident open = activeIncidents.get(service);
            if (breachReason != null && open == null) {
                Incident inc = new Incident(incidentIdSeq.getAndIncrement(), service, breachReason, System.currentTimeMillis());
                activeIncidents.put(service, inc);
                allIncidents.add(inc);
                System.out.println("[INCIDENT OPENED] #" + inc.id + " " + service + ": " + breachReason);
            } else if (breachReason == null && open != null) {
                open.resolvedAt = System.currentTimeMillis();
                activeIncidents.remove(service);
                System.out.println("[INCIDENT RESOLVED] #" + open.id + " " + service);
            }
        }
    }

    // --- read endpoints ---

    private void handleStatus(HttpExchange exchange) throws IOException {
        StringBuilder sb = new StringBuilder("{\n  \"services\": [\n");
        int i = 0, n = history.size();
        for (Map.Entry<String, Deque<Reading>> entry : history.entrySet()) {
            Reading latest;
            synchronized (entry.getValue()) {
                latest = entry.getValue().peekLast();
            }
            boolean ok = !activeIncidents.containsKey(entry.getKey());
            sb.append("    {\"service\": \"").append(entry.getKey()).append("\"")
              .append(", \"status\": \"").append(ok ? "OK" : "WARNING").append("\"")
              .append(", \"cpu\": ").append(latest != null ? latest.cpu() : 0)
              .append(", \"memory\": ").append(latest != null ? latest.memory() : 0)
              .append(", \"latencyMs\": ").append(latest != null ? latest.latencyMs() : 0)
              .append("}");
            if (++i < n) sb.append(",");
            sb.append("\n");
        }
        sb.append("  ]\n}");
        respond(exchange, 200, "application/json", sb.toString());
    }

    private void handleIncidents(HttpExchange exchange) throws IOException {
        StringBuilder sb = new StringBuilder("{\n  \"incidents\": [\n");
        for (int i = 0; i < allIncidents.size(); i++) {
            Incident inc = allIncidents.get(i);
            sb.append("    {\"id\": ").append(inc.id)
              .append(", \"service\": \"").append(inc.service).append("\"")
              .append(", \"reason\": \"").append(inc.reason.replace("\"", "'")).append("\"")
              .append(", \"active\": ").append(inc.isActive())
              .append(", \"startedAt\": ").append(inc.startedAt)
              .append(", \"resolvedAt\": ").append(inc.resolvedAt)
              .append("}");
            if (i < allIncidents.size() - 1) sb.append(",");
            sb.append("\n");
        }
        sb.append("  ]\n}");
        respond(exchange, 200, "application/json", sb.toString());
    }

    private void handleDashboard(HttpExchange exchange) throws IOException {
        String html = """
            <!DOCTYPE html>
            <html>
            <head>
              <title>Service Telemetry Dashboard</title>
              <style>
                body { font-family: system-ui, sans-serif; margin: 2rem; background: #f5f5f7; }
                h1 { font-size: 1.4rem; }
                table { border-collapse: collapse; width: 100%; margin-bottom: 2rem; background: white; }
                th, td { border: 1px solid #ddd; padding: 8px 12px; text-align: left; font-size: 0.9rem; }
                th { background: #eee; }
                .OK { color: #1a7f37; font-weight: bold; }
                .WARNING { color: #cf222e; font-weight: bold; }
                .active { color: #cf222e; font-weight: bold; }
                .resolved { color: #57606a; }
              </style>
            </head>
            <body>
              <h1>Service Health</h1>
              <table id="statusTable"><thead><tr><th>Service</th><th>Status</th><th>CPU %</th><th>Memory %</th><th>Latency ms</th></tr></thead><tbody></tbody></table>
              <h1>Incidents</h1>
              <table id="incidentTable"><thead><tr><th>ID</th><th>Service</th><th>Reason</th><th>State</th></tr></thead><tbody></tbody></table>
              <script>
                async function refresh() {
                  const s = await (await fetch('/status')).json();
                  const statusBody = document.querySelector('#statusTable tbody');
                  statusBody.innerHTML = s.services.map(x =>
                    `<tr><td>${x.service}</td><td class="${x.status}">${x.status}</td><td>${x.cpu.toFixed(1)}</td><td>${x.memory.toFixed(1)}</td><td>${x.latencyMs.toFixed(0)}</td></tr>`
                  ).join('');

                  const inc = await (await fetch('/incidents')).json();
                  const incBody = document.querySelector('#incidentTable tbody');
                  incBody.innerHTML = inc.incidents.slice().reverse().map(x =>
                    `<tr><td>#${x.id}</td><td>${x.service}</td><td>${x.reason}</td><td class="${x.active ? 'active' : 'resolved'}">${x.active ? 'ACTIVE' : 'resolved'}</td></tr>`
                  ).join('');
                }
                refresh();
                setInterval(refresh, 2000);
              </script>
            </body>
            </html>
            """;
        exchange.getResponseHeaders().add("Content-Type", "text/html");
        byte[] bytes = html.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private void respond(HttpExchange exchange, int status, String contentType, String body) throws IOException {
        exchange.getResponseHeaders().add("Content-Type", contentType);
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    public static void main(String[] args) throws IOException {
        new TelemetryCollector().start(7070);
    }
}
