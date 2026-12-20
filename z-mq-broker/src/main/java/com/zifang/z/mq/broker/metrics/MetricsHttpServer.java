package com.zifang.z.mq.broker.metrics;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * Broker 只读指标导出端点（JDK 内置 HttpServer，默认只绑回环）：
 * <ul>
 *   <li>{@code GET /metrics} → Prometheus 文本格式（{@link BrokerMetrics#toPrometheusFormat()}）；</li>
 *   <li>{@code GET /metrics.json} → JSON 格式（{@link BrokerMetrics#toJson()}）；</li>
 *   <li>非 GET 请求一律 405（只读，写请求不接受）。</li>
 * </ul>
 */
public class MetricsHttpServer {

    private static final Logger log = LogManager.getLogger(MetricsHttpServer.class);

    public static final String DEFAULT_BIND_HOST = "127.0.0.1";
    private static final String CONTENT_TYPE_PROM = "text/plain; version=0.0.4; charset=utf-8";
    private static final String CONTENT_TYPE_JSON = "application/json; charset=utf-8";

    private final HttpServer server;
    private final int port;
    private final String bindHost;

    public MetricsHttpServer(String host, int port) throws IOException {
        this.bindHost = (host == null || host.trim().isEmpty()) ? DEFAULT_BIND_HOST : host.trim();
        this.port = port;
        this.server = HttpServer.create(new InetSocketAddress(this.bindHost, port), 16);
        this.server.createContext("/metrics", new HttpHandler() {
            @Override
            public void handle(HttpExchange exchange) throws IOException {
                handleMetrics(exchange);
            }
        });
        this.server.createContext("/health", new HttpHandler() {
            @Override
            public void handle(HttpExchange exchange) throws IOException {
                handleHealth(exchange);
            }
        });
        this.server.setExecutor(java.util.concurrent.Executors.newSingleThreadExecutor(new java.util.concurrent.ThreadFactory() {
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "BrokerMetricsHttp");
                t.setDaemon(true);
                return t;
            }
        }));
    }

    public void start() {
        server.start();
        log.info("Broker metrics endpoint started: http://{}:{}/metrics (read-only)", bindHost, port);
    }

    public void shutdown() {
        server.stop(0);
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    public String getBindHost() {
        return bindHost;
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", "GET");
            writeResponse(exchange, 405, CONTENT_TYPE_JSON, "{\"error\":\"method not allowed; metrics endpoint is read-only\"}");
            return;
        }
        String path = exchange.getRequestURI().getPath();
        BrokerMetrics metrics = BrokerMetrics.getInstance();
        if (path.endsWith(".json")) {
            writeResponse(exchange, 200, CONTENT_TYPE_JSON, metrics.toJson());
            return;
        }
        writeResponse(exchange, 200, CONTENT_TYPE_PROM, metrics.toPrometheusFormat());
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().set("Allow", "GET");
            writeResponse(exchange, 405, CONTENT_TYPE_JSON, "{\"error\":\"method not allowed\"}");
            return;
        }
        writeResponse(exchange, 200, CONTENT_TYPE_JSON, "{\"status\":\"UP\"}");
    }

    private static void writeResponse(HttpExchange exchange, int status, String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(status, bytes.length);
        OutputStream out = exchange.getResponseBody();
        try {
            out.write(bytes);
        } finally {
            out.close();
        }
    }
}
