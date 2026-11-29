package com.leasefence.lock;

/**
 * 锁组件所有 Lua 脚本的集中定义。
 *
 * <p>Key 布局（{@code name} 为业务锁名，外层花括号是 Redis Cluster hash tag，
 * 保证同一把锁的所有 key 落在同一个 slot，Lua 才能同时操作它们）：
 * <ul>
 *     <li>KEYS[1] {@code {name}}           —— 锁 Hash，字段 owner / fencingToken / acquiredAt</li>
 *     <li>KEYS[2] {@code {name}:fencing:counter} —— 全局严格单调递增的 Fencing Token 计数器，
 *     生命周期独立于锁，<b>解锁与过期都不会清零</b></li>
 *     <li>KEYS[3] {@code {name}:waiters}   —— 公平等待队列 ZSET，member=ownerId，
 *     score=入队时间戳 + 等待超时时间（用于清理死掉的等待者）</li>
 *     <li>channel {@code {name}:ch}        —— 解锁/放弃排队时 PUBLISH 唤醒队头</li>
 * </ul>
 */
public final class LockScripts {

    private LockScripts() {
    }

    /**
     * 加锁 / 排队脚本，一次 EVAL 原子完成“清理过期等待者 → 尝试拿锁 → 入队”。
     * <p>KEYS: lockHash, counter, waiters
     * <p>ARGV: ownerId, leaseMillis, nowMillis, waitMillis
     * <p>返回 {@code {1, token, leaseMillis}} 表示拿锁成功；
     * {@code {0, 0, pttl}} 表示已入队等待，pttl 是当前锁剩余租约（毫秒），供客户端决定等待时长。
     */
    public static final String ACQUIRE = """
            -- 1. 清理已经超过自身等待超时的僵尸等待者
            redis.call('ZREMRANGEBYSCORE', KEYS[3], 0, tonumber(ARGV[3]))

            -- 2. 锁空闲，且队列为空或自己就是队头时才能拿锁（保证 FIFO 公平性）
            local head = redis.call('ZRANGE', KEYS[3], 0, 0)
            local canTake = false
            if redis.call('EXISTS', KEYS[1]) == 0 and (head[1] == nil or head[1] == ARGV[1]) then
                canTake = true
            end

            if canTake then
                -- 自己出队
                redis.call('ZREM', KEYS[3], ARGV[1])
                -- 计数器与锁生命周期分离：INCR 只增不减，解锁/过期都不清零
                local token = redis.call('INCR', KEYS[2])
                redis.call('HSET', KEYS[1], 'owner', ARGV[1],
                           'fencingToken', token, 'acquiredAt', ARGV[3])
                redis.call('PEXPIRE', KEYS[1], ARGV[2])
                return {1, token, tonumber(ARGV[2])}
            end

            -- 3. 拿不到锁：NX 入队，重试时保留首次入队位置（公平性的关键）
            redis.call('ZADD', KEYS[3], 'NX',
                       tonumber(ARGV[3]) + tonumber(ARGV[4]), ARGV[1])
            local ttl = redis.call('PTTL', KEYS[1])
            if ttl < 0 then
                -- 锁刚好被释放、但队头还有别人的极端窗口，给一个短退避
                ttl = 1000
            end
            return {0, 0, ttl}
            """;

    /**
     * 续期脚本：只有锁还存在且持有者身份匹配时才顺延租约，否则返回 0（锁已丢失）。
     * <p>KEYS: lockHash
     * <p>ARGV: ownerId, leaseMillis
     */
    public static final String RENEW = """
            if redis.call('EXISTS', KEYS[1]) == 0 then
                return 0
            end
            if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[1] then
                return 0
            end
            redis.call('PEXPIRE', KEYS[1], ARGV[2])
            return 1
            """;

    /**
     * 解锁脚本：身份不匹配（租约过期后被别人抢走）时拒绝删除，杜绝误删新持有者的锁。
     * <p>KEYS: lockHash, waiters
     * <p>ARGV: ownerId, channel
     * <p>返回 1=成功释放，0=自己已不是持有者（锁丢失）。无论是否删除成功都 PUBLISH，
     * 防止锁因过期消失时队头无人唤醒。
     */
    public static final String UNLOCK = """
            if redis.call('EXISTS', KEYS[1]) == 0 then
                redis.call('PUBLISH', ARGV[2], 'wake')
                return 0
            end
            if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[1] then
                return 0
            end
            redis.call('DEL', KEYS[1])
            redis.call('PUBLISH', ARGV[2], 'wake')
            return 1
            """;

    /**
     * 放弃排队：自己移出等待队列并唤醒可能的下一个等待者。
     * <p>KEYS: waiters
     * <p>ARGV: ownerId, channel
     */
    public static final String CANCEL_WAIT = """
            redis.call('ZREM', KEYS[1], ARGV[1])
            redis.call('PUBLISH', ARGV[2], 'wake')
            return 1
            """;
}
