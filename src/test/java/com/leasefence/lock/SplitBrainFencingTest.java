package com.leasefence.lock;

import com.leasefence.AbstractRedisTest;
import com.leasefence.storage.FencingViolationException;
import com.leasefence.storage.InMemoryFencingStorage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 场景三（最关键的脑裂用例）：
 * <ol>
 *     <li>A 拿到 token=1 后停掉 Watchdog，模拟长时间 GC 假死；</li>
 *     <li>租约到期，B 抢到 token=2 并把数据写成 B；</li>
 *     <li>A 苏醒，拿着过期的 token=1 去写同一个资源 Key；</li>
 *     <li>存储侧 Fencing 校验直接拒绝，最终数据保持 B 的值。</li>
 * </ol>
 * 同时验证 A 的 unlock 不会误删 B 刚抢到的锁。
 */
class SplitBrainFencingTest extends AbstractRedisTest {

    private final String lockKey = "split-brain-" + UUID.randomUUID();
    private final String resourceKey = "resource:" + UUID.randomUUID();

    @AfterEach
    void cleanup() {
        cleanupLock(lockKey);
    }

    @Test
    void staleHolderWithOldFencingTokenIsRejectedByStorage() throws Exception {
        InMemoryFencingStorage storage = new InMemoryFencingStorage();

        try (LeaseFenceClient clientA = new LeaseFenceClient(pool);
             LeaseFenceClient clientB = new LeaseFenceClient(pool)) {

            // 1. A 拿锁，token=1，租约 3 秒
            LockLease leaseA = clientA.lock(lockKey, Duration.ofSeconds(3));
            long tokenA = leaseA.fencingToken();
            assertEquals(1L, tokenA);

            // A 先正常写一次，成功
            storage.write(resourceKey, "A-initial", tokenA);
            assertEquals("A-initial", storage.read(resourceKey).orElseThrow());

            // 2. 模拟 GC 假死：停掉 Watchdog，A 进程“冻结”，租约不再顺延
            leaseA.stopAutoRenew();

            // 3. 等待租约自然过期
            Thread.sleep(Duration.ofSeconds(4).toMillis());
            try (var jedis = pool.getResource()) {
                assertTrue(!jedis.exists(LeaseFenceClient.lockKey(lockKey)),
                        "租约到期后 Redis 中的锁应自动消失");
            }

            // 4. B 正常抢到锁，拿到更大的 token=2
            LockLease leaseB = clientB.tryLock(lockKey, Duration.ofSeconds(3), Duration.ofSeconds(5));
            assertEquals(2L, leaseB.fencingToken(), "B 拿到的 token 必须严格大于 A");

            // B 写入，存储接受
            storage.write(resourceKey, "B-value", leaseB.fencingToken());
            assertEquals("B-value", storage.read(resourceKey).orElseThrow());
            assertEquals(2L, storage.currentToken(resourceKey));

            // 5. A“苏醒”，它本地还以为自己持锁，拿着过期 token=1 再写同一资源
            FencingViolationException violation = assertThrows(
                    FencingViolationException.class,
                    () -> storage.write(resourceKey, "A-stale-overwrite", tokenA),
                    "存储必须拒绝过期 Fencing Token 的写入");
            assertEquals(tokenA, violation.rejectedToken());
            assertEquals(2L, violation.currentToken());

            // 最终数据保持 B 的值，没有被旧持有者覆盖
            assertEquals("B-value", storage.read(resourceKey).orElseThrow(),
                    "脑裂发生后最终数据必须保持新持有者 B 的值");

            // 6. A 尝试解锁：身份校验失败，绝不能删掉 B 持有的锁
            boolean aUnlockResult = leaseA.unlock();
            assertTrue(!aUnlockResult, "A 的解锁必须因 owner 不匹配而失败");
            try (var jedis = pool.getResource()) {
                assertEquals(leaseB.ownerId(),
                        jedis.hget(LeaseFenceClient.lockKey(lockKey), "owner"),
                        "B 的锁不能被 A 误删");
            }

            leaseB.unlock();
        }
    }
}
