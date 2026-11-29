package com.leasefence.storage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 存储层 Fencing 校验的纯单元测试（不需要 Redis）。
 */
class InMemoryFencingStorageTest {

    private InMemoryFencingStorage storage;

    @BeforeEach
    void setUp() {
        storage = new InMemoryFencingStorage();
    }

    @Test
    void acceptsIncreasingTokensAndRejectsStaleOnes() {
        storage.write("k1", "v1", 1);
        storage.write("k1", "v2", 2);
        assertEquals("v2", storage.read("k1").orElseThrow());
        assertEquals(2L, storage.currentToken("k1"));

        // 更小的 token：拒绝
        FencingViolationException ex = assertThrows(
                FencingViolationException.class, () -> storage.write("k1", "stale", 1));
        assertEquals(1L, ex.rejectedToken());
        assertEquals(2L, ex.currentToken());

        // 相等的 token（同 token 重放）：同样拒绝
        assertThrows(FencingViolationException.class, () -> storage.write("k1", "replay", 2));

        // 拒绝后原值不变
        assertEquals("v2", storage.read("k1").orElseThrow());

        // 不同资源的 token 序列互不影响
        storage.write("k2", "other", 1);
        assertEquals("other", storage.read("k2").orElseThrow());
    }

    @Test
    void rejectsNonPositiveToken() {
        assertThrows(IllegalArgumentException.class, () -> storage.write("k", "v", 0));
    }

    @Test
    void emptyResourceHasZeroToken() {
        assertEquals(0L, storage.currentToken("never-written"));
        assertTrue(storage.read("never-written").isEmpty());
    }
}
