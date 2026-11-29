package com.leasefence.storage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * HTTP 存储服务的端到端冒烟测试，仅依赖 JDK HttpClient，不需要 Redis。
 */
class HttpFencingStorageServerTest {

    private HttpFencingStorageServer server;
    private final int port = 18099;
    private final HttpClient client = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    void httpWriteAcceptsFreshTokenAndRejectsStaleToken() throws Exception {
        server = new HttpFencingStorageServer(port);
        server.start();

        HttpResponse<String> ok1 = postWrite("doc:1", "first", 1);
        assertEquals(200, ok1.statusCode());

        HttpResponse<String> ok2 = postWrite("doc:1", "second", 2);
        assertEquals(200, ok2.statusCode());

        HttpResponse<String> stale = postWrite("doc:1", "stale", 1);
        assertEquals(409, stale.statusCode(), "过期 token 必须返回 409");

        HttpResponse<String> read = client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/read?key=doc:1"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, read.statusCode());
        assertEquals("second", read.body());
    }

    private HttpResponse<String> postWrite(String key, String body, long token) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port
                        + "/write?key=" + key + "&token=" + token))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
