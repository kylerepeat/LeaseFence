package com.leasefence;

import org.junit.jupiter.api.BeforeAll;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.time.Duration;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 集成测试基类：连真实 Redis（默认 localhost:6379，可用 -Dredis.host/-Dredis.port 覆盖）。
 * Redis 不可用时通过 JUnit Assumption 跳过而不是失败，保证离线环境下构建本身是绿的；
 * 本地按 README 起好 Redis 后，所有场景会完整执行。
 */
public abstract class AbstractRedisTest {

    protected static final String REDIS_HOST = System.getProperty("redis.host", "localhost");
    protected static final int REDIS_PORT =
            Integer.parseInt(System.getProperty("redis.port", "6379"));

    protected static JedisPool pool;

    @BeforeAll
    static void verifyRedisAvailable() {
        boolean reachable;
        try (JedisPool probe = buildPool()) {
            probe.getResource().ping();
            reachable = true;
        } catch (RuntimeException e) {
            reachable = false;
            System.err.println("[跳过集成测试] Redis 不可达 "
                    + REDIS_HOST + ":" + REDIS_PORT + " -> " + e.getMessage());
        }
        assumeTrue(reachable, "需要本地 Redis 才能运行集成测试");
        pool = buildPool();
    }

    private static JedisPool buildPool() {
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(32);
        config.setMinIdle(4);
        int timeoutMs = (int) Duration.ofSeconds(5).toMillis();
        // Jedis 5.1.x 的 (poolConfig, host, port, timeout) 构造器
        return new JedisPool(config, REDIS_HOST, REDIS_PORT, timeoutMs);
    }

    /** 删除某把锁相关的全部 key（锁、计数器、等待队列），保证用例之间互不干扰。 */
    protected void cleanupLock(String key) {
        try (var jedis = pool.getResource()) {
            jedis.del(
                    "{" + key + "}",
                    "{" + key + "}:fencing:counter",
                    "{" + key + "}:waiters");
        }
    }

    /** 轮询等待条件成立，避免测试里硬编码 sleep。 */
    protected static boolean waitUntil(Duration timeout, SupplierWithCondition condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try {
                if (condition.get()) {
                    return true;
                }
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }
        try {
            return condition.get();
        } catch (RuntimeException e) {
            return false;
        }
    }

    @FunctionalInterface
    protected interface SupplierWithCondition {
        boolean get();
    }
}
