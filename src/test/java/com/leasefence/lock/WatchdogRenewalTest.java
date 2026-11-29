package com.leasefence.lock;

import com.leasefence.AbstractRedisTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 场景一：租约 3 秒，业务跑 8 秒，Watchdog 必须把锁稳稳续住不丢失。
 */
class WatchdogRenewalTest extends AbstractRedisTest {

    private final String lockKey = "watchdog-" + UUID.randomUUID();

    @AfterEach
    void cleanup() {
        cleanupLock(lockKey);
    }

    @Test
    void leaseOf3SecondsSurvives8SecondsOfBusinessWithWatchdog() throws Exception {
        try (LeaseFenceClient client = new LeaseFenceClient(pool)) {
            LockLease lease = client.lock(lockKey, Duration.ofSeconds(3));
            assertNotNull(lease);
            long firstToken = lease.fencingToken();
            assertEquals(3000, lease.leaseMillis());

            // 业务执行 8 秒，远超 3 秒租约；Watchdog 每 1 秒续期一次
            long start = System.currentTimeMillis();
            Thread.sleep(Duration.ofSeconds(8).toMillis());
            long elapsed = System.currentTimeMillis() - start;
            assertTrue(elapsed >= 8000);

            // 本地视角仍然有效
            assertTrue(lease.valid(), "Watchdog 续期期间租约必须保持有效");

            // Redis 视角：锁仍在、owner 没变、剩余 TTL 被反复顺延
            try (Jedis jedis = pool.getResource()) {
                String redisKey = LeaseFenceClient.lockKey(lockKey);
                assertTrue(jedis.exists(redisKey), "8 秒后锁必须仍然存在于 Redis");
                assertEquals(lease.ownerId(), jedis.hget(redisKey, "owner"),
                        "持有者身份不能变");
                long ttl = jedis.pttl(redisKey);
                assertTrue(ttl > 2000, "锁 TTL 应被 Watchdog 刷新，实际剩余 " + ttl + "ms");
                assertEquals(String.valueOf(firstToken), jedis.hget(redisKey, "fencingToken"),
                        "同一次持有期间 fencing token 不变");
            }

            // 正常释放
            assertTrue(lease.unlock());
            try (Jedis jedis = pool.getResource()) {
                assertTrue(jedis.exists(LeaseFenceClient.counterKey(lockKey)),
                        "解锁不能清零 fencing 计数器");
            }
        }
    }
}
