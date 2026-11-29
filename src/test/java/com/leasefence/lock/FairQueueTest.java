package com.leasefence.lock;

import com.leasefence.AbstractRedisTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 场景二：三个客户端先后排队抢同一把锁，解锁后队头立即被 Pub/Sub 唤醒，
 * 且拿到的 Fencing Token 严格单调递增、FIFO 顺序严格。
 */
class FairQueueTest extends AbstractRedisTest {

    private final String lockKey = "fair-queue-" + UUID.randomUUID();

    @AfterEach
    void cleanup() {
        cleanupLock(lockKey);
    }

    @Test
    void threeClientsQueueInFifoOrderAndTokensAreStrictlyIncreasing() throws Exception {
        // 每个客户端独立实例，模拟三个独立进程/节点
        LeaseFenceClient clientA = new LeaseFenceClient(pool);
        LeaseFenceClient clientB = new LeaseFenceClient(pool);
        LeaseFenceClient clientC = new LeaseFenceClient(pool);
        try (clientA; clientB; clientC) {

            // A 先拿到锁，给足租约保证排队期间不会自然过期
            LockLease leaseA = clientA.lock(lockKey, Duration.ofSeconds(60));
            long tokenA = leaseA.fencingToken();
            assertEquals(1L, tokenA, "全新锁的第一个 token 应为 1");

            ExecutorService pool2 = Executors.newFixedThreadPool(2);
            try {
                // B、C 严格按先后发起排队
                Future<LockLease> futureB = pool2.submit(
                        () -> clientB.tryLock(lockKey, Duration.ofSeconds(60), Duration.ofSeconds(30)));
                assertTrue(waitUntil(Duration.ofSeconds(5),
                        () -> clientB.waitingCount(lockKey) == 1), "B 应已进入等待队列");

                Future<LockLease> futureC = pool2.submit(
                        () -> clientC.tryLock(lockKey, Duration.ofSeconds(60), Duration.ofSeconds(30)));
                assertTrue(waitUntil(Duration.ofSeconds(5),
                        () -> clientB.waitingCount(lockKey) == 2), "C 应排在 B 后面");

                // A 解锁，队头 B 应被 Pub/Sub 立即唤醒（不靠轮询等满租约）
                long unlockAt = System.currentTimeMillis();
                leaseA.unlock();

                LockLease leaseB = futureB.get(5, java.util.concurrent.TimeUnit.SECONDS);
                long wakeLatencyB = System.currentTimeMillis() - unlockAt;
                assertTrue(wakeLatencyB < 2000,
                        "B 应被 Pub/Sub 立即唤醒，实际等待 " + wakeLatencyB + "ms");
                long tokenB = leaseB.fencingToken();
                assertTrue(tokenB > tokenA, "token 必须严格递增: " + tokenA + " -> " + tokenB);

                // B 解锁，C 同样立即被唤醒
                long unlockBAt = System.currentTimeMillis();
                leaseB.unlock();
                LockLease leaseC = futureC.get(5, java.util.concurrent.TimeUnit.SECONDS);
                long wakeLatencyC = System.currentTimeMillis() - unlockBAt;
                assertTrue(wakeLatencyC < 2000,
                        "C 应被 Pub/Sub 立即唤醒，实际等待 " + wakeLatencyC + "ms");
                long tokenC = leaseC.fencingToken();
                assertTrue(tokenC > tokenB, "token 必须严格递增: " + tokenB + " -> " + tokenC);

                // FIFO 顺序与 token 严格递增：A=1、B=2、C=3，且 B 先于 C 被唤醒拿到锁
                assertEquals(List.of(1L, 2L, 3L), List.of(tokenA, tokenB, tokenC),
                        "FIFO 获得顺序与 token 严格递增顺序一致");

                leaseC.unlock();
            } finally {
                pool2.shutdownNow();
            }

            // 全部解锁后：锁 key 消失，但 fencing 计数器留存且值为 3
            try (var jedis = pool.getResource()) {
                assertTrue(!jedis.exists(LeaseFenceClient.lockKey(lockKey)),
                        "全部释放后锁 key 应消失");
                assertEquals("3", jedis.get(LeaseFenceClient.counterKey(lockKey)),
                        "计数器独立于锁生命周期，解锁不清零");
                assertEquals(0L, clientA.waitingCount(lockKey), "等待队列应清空");
            }
        }
    }
}
