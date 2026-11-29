package com.leasefence.storage;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * 独立轻量 HTTP 存储服务，包装 {@link InMemoryFencingStorage}，仅依赖 JDK 自带 HttpServer。
 *
 * <p>接口：
 * <ul>
 *     <li>{@code POST /write?key=资源Key&token=FencingToken}，请求体即写入内容；
 *     token 过期返回 409，并在响应体给出当前最大 token</li>
 *     <li>{@code GET  /read?key=资源Key}，返回当前值，未写入返回 404</li>
 *     <li>{@code GET  /token?key=资源Key}，返回已接受的最大 token</li>
 * </ul>
 *
 * <p>启动：{@code new HttpFencingStorageServer(18080).start()}，或直接运行本类的 main。
 */
public final class HttpFencingStorageServer {

    private static final Logger log = LoggerFactory.getLogger(HttpFencingStorageServer.class);

    private final int port;
    private final FencingStorage storage;
    private volatile HttpServer server;

    public HttpFencingStorageServer(int port) {
        this(port, new InMemoryFencingStorage());
    }

    public HttpFencingStorageServer(int port, FencingStorage storage) {
        this.port = port;
        this.storage = storage;
    }

    public void start() {
        try {
            HttpServer httpServer = HttpServer.create(new InetSocketAddress(port), 0);
            httpServer.createContext("/write", this::handleWrite);
            httpServer.createContext("/read", this::handleRead);
            httpServer.createContext("/token", this::handleToken);
            httpServer.setExecutor(Executors.newFixedThreadPool(4));
            httpServer.start();
            this.server = httpServer;
            log.info("Fencing 存储 HTTP 服务已启动，端口 {}", port);
        } catch (IOException e) {
            throw new IllegalStateException("启动 HTTP 存储服务失败，端口 " + port, e);
        }
    }

    public void stop() {
        HttpServer s = server;
        if (s != null) {
            s.stop(0);
            server = null;
        }
    }

    private void handleWrite(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            respond(exchange, 405, "method not allowed");
            return;
        }
        Map<String, String> params = parseQuery(exchange.getRequestURI());
        String key = params.get("key");
        String tokenRaw = params.get("token");
        if (key == null || tokenRaw == null) {
            respond(exchange, 400, "missing key or token");
            return;
        }
        long token;
        try {
            token = Long.parseLong(tokenRaw);
        } catch (NumberFormatException e) {
            respond(exchange, 400, "invalid token");
            return;
        }
        String value = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        try {
            storage.write(key, value, token);
            respond(exchange, 200, "OK");
        } catch (FencingViolationException e) {
            respond(exchange, 409, e.getMessage());
        }
    }

    private void handleRead(HttpExchange exchange) throws IOException {
        Map<String, String> params = parseQuery(exchange.getRequestURI());
        String key = params.get("key");
        if (key == null) {
            respond(exchange, 400, "missing key");
            return;
        }
        if (storage.read(key).isEmpty()) {
            respond(exchange, 404, "not found");
        } else {
            respond(exchange, 200, storage.read(key).get());
        }
    }

    private void handleToken(HttpExchange exchange) throws IOException {
        Map<String, String> params = parseQuery(exchange.getRequestURI());
        String key = params.get("key");
        if (key == null) {
            respond(exchange, 400, "missing key");
            return;
        }
        respond(exchange, 200, String.valueOf(storage.currentToken(key)));
    }

    private static Map<String, String> parseQuery(URI uri) {
        Map<String, String> result = new java.util.HashMap<>();
        String query = uri.getRawQuery();
        if (query == null || query.isEmpty()) {
            return result;
        }
        for (String pair : query.split("&")) {
            int idx = pair.indexOf('=');
            if (idx > 0) {
                String k = java.net.URLDecoder.decode(pair.substring(0, idx), StandardCharsets.UTF_8);
                String v = java.net.URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8);
                result.put(k, v);
            }
        }
        return result;
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    /** 便捷入口：{@code mvn compile exec:java} 或 IDE 中直接运行，默认 18080 端口。 */
    public static void main(String[] args) {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 18080;
        HttpFencingStorageServer httpServer = new HttpFencingStorageServer(port);
        httpServer.start();
        Runtime.getRuntime().addShutdownHook(new Thread(httpServer::stop));
    }
}
