package com.leasefence.lock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPubSub;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 带 Fencing Token 的分布式租约锁客户端。
 *
 * <p>核心保证：
 * <ul>
 *     <li><b>原子性</b>：加锁/续期/解锁/放弃排队全部由 Lua 脚本在 Redis 单线程内原子执行；</li>
 *     <li><b>Fencing Token</b>：每次成功拿锁签发一个严格单调递增的 token，计数器
 *     （{@code {name}:fencing:counter}）独立于锁的生命周期，解锁、过期都不清零；</li>
 *     <li><b>Watchdog 自动续期</b>：拿锁后后台按 {@code lease/3} 周期续期，
 *     续期脚本严格校验持有者身份，身份不匹配即认定锁丢失；</li>
 *     <li><b>公平排队</b>：等待者进入 ZSET 队列，靠 Redis Pub/Sub 唤醒，空转仅出现在
 *     消息丢失等极端情况的兜底超时上，不会打满 Redis；</li>
 *     <li><b>防误删</b>：解锁脚本先比对 owner 再 DEL，旧持有者苏醒后无法删掉别人的锁。</li>
 * </ul>
 *
 * <p>典型用法：
 * <pre>{@code
 * try (LockLease lease = client.lock("order:42", Duration.ofSeconds(10))) {
 *     storage.write("order:42", payload, lease.fencingToken());
 * }
 * }</pre>
 *
 * <p>线程安全：单个实例可被多线程共享，内部使用守护线程调度 Watchdog。
 */
public final class LeaseFenceClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LeaseFenceClient.class);

    private final JedisPool pool;
    private final ScheduledExecutorService watchdog;
    private final String clientId;
    private final AtomicLong ownerSeq = new AtomicLong();
    private final boolean ownsPool;

    /**
     * @param pool 外部管理的 Jedis 连接池，生命周期由调用方负责
     */
    public LeaseFenceClient(JedisPool pool) {
        this(pool, "leasefence-" + UUID.randomUUID(), false);
    }

    /** 便捷构造：自建连接池，{@link #close()} 时一并关闭。 */
    public LeaseFenceClient(String host, int port) {
        this(new JedisPool(host, port), "leasefence-" + UUID.randomUUID(), true);
    }

    private LeaseFenceClient(JedisPool pool, String clientId, boolean ownsPool) {
        this.pool = pool;
        this.clientId = clientId;
        this.ownsPool = ownsPool;
        this.watchdog = Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "leasefence-watchdog-" + clientId);
            t.setDaemon(true);
            return t;
        });
    }

    // ------------------------------------------------------------------
    // 加锁
    // ------------------------------------------------------------------

    /** 无限等待拿锁，默认租约 30 秒（由 Watchdog 自动续期）。 */
    public LockLease lock(String key, Duration lease) {
        return tryLock(key, lease, Long.MAX_VALUE, true);
    }

    /** 在 waitTimeout 内排队拿锁，超时返回 null。 */
    public LockLease tryLock(String key, Duration lease, Duration waitTimeout) {
        return tryLock(key, lease, waitTimeout.toMillis(), true);
    }

    /**
     * 立即尝试一次，拿不到（需要排队）直接返回 null，不阻塞。
     */
    public LockLease tryLockOnce(String key, Duration lease) {
        return tryLock(key, lease, 0L, true);
    }

    /**
     * 内部统一入口。
     *
     * @param autoRenew 是否挂 Watchdog（测试脑裂时传 false，或拿到后手动 stopAutoRenew）
     */
    LockLease tryLock(String key, Duration lease, long waitMillis, boolean autoRenew) {
        long leaseMs = lease.toMillis();
        if (leaseMs <= 0) {
            throw new IllegalArgumentException("lease 必须为正数");
        }
        String ownerId = clientId + ":" + ownerSeq.incrementAndGet();

        // 先订阅唤醒频道，再执行加锁脚本，杜绝“入队成功但错过唤醒消息”的竞态
        String channel = lockChannel(key);
        ChannelSubscriber sub = new ChannelSubscriber(channel);
        sub.start();
        boolean subscribed = sub.awaitSubscribed(2000);
        if (!subscribed) {
            sub.closeQuietly();
            throw new LockException("订阅锁频道超时: " + channel);
        }

        final long deadline = waitMillis == Long.MAX_VALUE
                ? Long.MAX_VALUE : System.currentTimeMillis() + waitMillis;
        boolean enqueued = false;
        try {
            while (true) {
                long now = System.currentTimeMillis();
                long remaining = deadline == Long.MAX_VALUE
                        ? Long.MAX_VALUE : Math.max(0, deadline - now);
                List<Long> reply = evalAcquire(key, ownerId, leaseMs, now, remaining);
                long code = reply.get(0);
                if (code == 1L) {
                    long token = reply.get(1);
                    long grantedLease = reply.get(2);
                    LockLeaseImpl leaseHandle =
                            new LockLeaseImpl(key, ownerId, token, grantedLease);
                    if (autoRenew) {
                        leaseHandle.startWatchdog();
                    }
                    // 拿锁成功后不再需要监听唤醒
                    sub.closeQuietly();
                    log.debug("拿锁成功 key={} owner={} token={} lease={}ms",
                            key, ownerId, token, grantedLease);
                    return leaseHandle;
                }

                // 拿不到：acquire 脚本已保证自己在队列中
                long pttl = reply.get(2);
                if (!enqueued) {
                    log.debug("锁被占用，进入公平队列 key={} owner={} 当前租约剩余={}ms",
                            key, ownerId, pttl);
                    enqueued = true;
                }
                if (remaining <= 0) {
                    cancelWait(key, ownerId);
                    sub.closeQuietly();
                    log.debug("排队超时，放弃 key={} owner={}", key, ownerId);
                    return null;
                }
                // 等到“当前锁租约到期 + 唤醒消息”两者中先到的一个；
                // 唤醒是常态，租约到期只是 Pub/Sub 消息丢失时的兜底，避免永久睡眠
                long sleep = Math.min(pttl + 200, remaining);
                if (!sub.awaitMessage(sleep)) {
                    // 超时是正常兜底路径，回到循环重新尝试 acquire（脚本会校验自己仍是队头）
                    log.trace("等待唤醒超时，重试 acquire key={} owner={}", key, ownerId);
                }
            }
        } catch (RuntimeException e) {
            // 出错路径：若已入队必须把自己摘干净，避免僵尸成员堵住队头
            try {
                if (enqueued) {
                    cancelWait(key, ownerId);
                }
            } catch (RuntimeException cleanupError) {
                e.addSuppressed(cleanupError);
            }
            sub.closeQuietly();
            throw e;
        }
    }

    // ------------------------------------------------------------------
    // 观测
    // ------------------------------------------------------------------

    /** 当前公平队列中的等待者数量（测试/运维观测用）。 */
    public long waitingCount(String key) {
        try (Jedis jedis = pool.getResource()) {
            Object count = jedis.eval("return redis.call('ZCARD', KEYS[1])",
                    List.of(waitersKey(key)), List.of());
            return ((Number) count).longValue();
        }
    }

    // ------------------------------------------------------------------
    // Redis 交互
    // ------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private List<Long> evalAcquire(String key, String ownerId, long leaseMs,
                                   long now, long waitMillis) {
        try (Jedis jedis = pool.getResource()) {
            Object reply = jedis.eval(
                    LockScripts.ACQUIRE,
                    List.of(lockKey(key), counterKey(key), waitersKey(key)),
                    List.of(ownerId, String.valueOf(leaseMs),
                            String.valueOf(now), String.valueOf(waitMillis)));
            return (List<Long>) reply;
        }
    }

    private boolean renew(String key, String ownerId, long leaseMs) {
        try (Jedis jedis = pool.getResource()) {
            Object reply = jedis.eval(
                    LockScripts.RENEW,
                    List.of(lockKey(key)),
                    List.of(ownerId, String.valueOf(leaseMs)));
            return ((Number) reply).longValue() == 1L;
        }
    }

    private boolean release(String key, String ownerId) {
        try (Jedis jedis = pool.getResource()) {
            Object reply = jedis.eval(
                    LockScripts.UNLOCK,
                    List.of(lockKey(key), waitersKey(key)),
                    List.of(ownerId, lockChannel(key)));
            return ((Number) reply).longValue() == 1L;
        }
    }

    private void cancelWait(String key, String ownerId) {
        try (Jedis jedis = pool.getResource()) {
            jedis.eval(
                    LockScripts.CANCEL_WAIT,
                    List.of(waitersKey(key)),
                    List.of(ownerId, lockChannel(key)));
        }
    }

    // ------------------------------------------------------------------
    // Key 命名：统一 hash tag，兼容 Redis Cluster
    // ------------------------------------------------------------------

    static String lockKey(String key) {
        return "{" + key + "}";
    }

    static String counterKey(String key) {
        return "{" + key + "}:fencing:counter";
    }

    static String waitersKey(String key) {
        return "{" + key + "}:waiters";
    }

    static String lockChannel(String key) {
        return "{" + key + "}:ch";
    }

    @Override
    public void close() {
        watchdog.shutdownNow();
        if (ownsPool) {
            pool.close();
        }
    }

    // ------------------------------------------------------------------
    // 租约句柄
    // ------------------------------------------------------------------

    private final class LockLeaseImpl implements LockLease {

        private final String key;
        private final String ownerId;
        private final long fencingToken;
        private final long leaseMillis;
        private final AtomicLong renewVersion = new AtomicLong();
        private volatile boolean released;
        private volatile boolean valid = true;
        private volatile ScheduledFuture<?> watchdogFuture;

        LockLeaseImpl(String key, String ownerId, long fencingToken, long leaseMillis) {
            this.key = key;
            this.ownerId = ownerId;
            this.fencingToken = fencingToken;
            this.leaseMillis = leaseMillis;
        }

        void startWatchdog() {
            // 租约的 1/3 周期续期，留出两次失败重试余量
            long period = Math.max(1, leaseMillis / 3);
            watchdogFuture = watchdog.scheduleAtFixedRate(() -> {
                long version = renewVersion.incrementAndGet();
                try {
                    boolean ok = renew(key, ownerId, leaseMillis);
                    if (!ok) {
                        valid = false;
                        log.warn("续期失败，租约已丢失 key={} owner={} token={}",
                                key, ownerId, fencingToken);
                        cancelWatchdog(version);
                    } else {
                        log.trace("续期成功 key={} owner={}", key, ownerId);
                    }
                } catch (RuntimeException e) {
                    // 单次网络抖动不立即判死，下个周期继续尝试；连续失败到租约耗尽由 Redis 侧过期兜底
                    log.warn("续期异常，下个周期重试 key={} owner={}: {}",
                            key, ownerId, e.toString());
                }
            }, period, period, TimeUnit.MILLISECONDS);
        }

        private void cancelWatchdog(long version) {
            // 只允许最新一次调度决策停掉自己，避免 unlock 与续期回调竞态后又被重新拉起
            ScheduledFuture<?> f = watchdogFuture;
            if (f != null && renewVersion.get() == version) {
                f.cancel(false);
            }
        }

        @Override
        public String key() {
            return key;
        }

        @Override
        public String ownerId() {
            return ownerId;
        }

        @Override
        public long fencingToken() {
            return fencingToken;
        }

        @Override
        public long leaseMillis() {
            return leaseMillis;
        }

        @Override
        public boolean valid() {
            return valid && !released;
        }

        @Override
        public void stopAutoRenew() {
            ScheduledFuture<?> f = watchdogFuture;
            if (f != null) {
                f.cancel(false);
            }
            log.info("已手动停止自动续期 key={} owner={} token={}，租约将在 {}ms 后自然过期",
                    key, ownerId, fencingToken, leaseMillis);
        }

        @Override
        public boolean unlock() {
            if (released) {
                return false;
            }
            released = true;
            // 先停 Watchdog 再解锁，防止“解锁成功瞬间又被续期”的交错
            ScheduledFuture<?> f = watchdogFuture;
            if (f != null) {
                f.cancel(false);
            }
            boolean removed = release(key, ownerId);
            if (!removed) {
                valid = false;
                log.warn("解锁时锁已不属于自己（可能已过期被他人抢占），未误删 key={} owner={}",
                        key, ownerId);
            }
            return removed;
        }
    }

    // ------------------------------------------------------------------
    // Pub/Sub 订阅器：独立 Jedis 连接阻塞接收唤醒消息
    // ------------------------------------------------------------------

    private final class ChannelSubscriber implements AutoCloseable {

        private final String channel;
        private final CountDownLatch subscribed = new CountDownLatch(1);
        // 用“序号 + wait/notify”而不是每次 new CountDownLatch：
        // 先在锁内快照当前序号再等待，唤醒消息无论何时到达都不会丢
        private final Object signal = new Object();
        private long messageSeq;
        private volatile JedisPubSub pubSub;
        private volatile Thread subscriberThread;
        private volatile boolean closed;

        private ChannelSubscriber(String channel) {
            this.channel = channel;
        }

        void start() {
            subscriberThread = new Thread(() -> {
                // try-with-resources 只在 subscribe() 正常/异常返回后关闭连接，
                // 绝不从外部线程直接 close 一个正阻塞在订阅态的连接（否则会把
                // 订阅态的脏连接还给连接池，毒化后续普通命令）
                try (Jedis jedis = pool.getResource()) {
                    JedisPubSub sub = new JedisPubSub() {
                        @Override
                        public void onMessage(String ch, String msg) {
                            synchronized (signal) {
                                messageSeq++;
                                signal.notifyAll();
                            }
                        }

                        @Override
                        public void onSubscribe(String ch, int subscribedChannels) {
                            subscribed.countDown();
                        }
                    };
                    pubSub = sub;
                    // 关闭发生在订阅建立之前：直接退出，让 try-with-resources 干净归还
                    if (closed) {
                        subscribed.countDown();
                        return;
                    }
                    jedis.subscribe(sub, channel);
                } catch (RuntimeException e) {
                    subscribed.countDown();
                    if (!closed) {
                        log.warn("锁频道订阅结束 channel={}: {}", channel, e.toString());
                    }
                }
            }, "leasefence-sub-" + channel);
            subscriberThread.setDaemon(true);
            subscriberThread.start();
        }

        boolean awaitSubscribed(long timeoutMillis) {
            try {
                return subscribed.await(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new LockException("等待订阅确认被中断", e);
            }
        }

        /**
         * 等待一次唤醒消息。返回 true 表示期间收到了消息，false 表示超时（兜底轮询路径）。
         * 在 synchronized 块内快照序号，保证快照之前到达的消息也能被观察到，不丢唤醒。
         */
        boolean awaitMessage(long timeoutMillis) {
            long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            synchronized (signal) {
                long startSeq = messageSeq;
                while (messageSeq == startSeq) {
                    long remainingMillis = TimeUnit.NANOSECONDS.toMillis(
                            deadlineNanos - System.nanoTime());
                    if (remainingMillis <= 0) {
                        return false;
                    }
                    try {
                        signal.wait(remainingMillis);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new LockException("等待锁唤醒被中断", e);
                    }
                }
                return true;
            }
        }

        @Override
        public void close() {
            closeQuietly();
        }

        /**
         * 通过 {@code unsubscribe()} 让阻塞的 subscribe() 正常返回，订阅线程的
         * try-with-resources 再干净地归还连接，杜绝脏连接回流连接池。
         */
        void closeQuietly() {
            if (closed) {
                return;
            }
            closed = true;
            JedisPubSub sub = pubSub;
            if (sub != null && sub.isSubscribed()) {
                try {
                    sub.unsubscribe();
                } catch (RuntimeException ignored) {
                    // 订阅线程自身会结束并归还连接
                }
            }
        }
    }
}
