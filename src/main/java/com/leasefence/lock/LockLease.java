package com.leasefence.lock;

/**
 * 一次成功持有的租约句柄。
 *
 * <p>实现 {@link AutoCloseable}，可直接用 try-with-resources 保证释放；
 * 也可以手动调用 {@link #unlock()}，并通过返回值判断自己是否仍是持有者。
 */
public interface LockLease extends AutoCloseable {

    /** 业务锁名。 */
    String key();

    /** 本次持有的唯一持有者 ID（Redis Hash 中的 owner 字段）。 */
    String ownerId();

    /**
     * 加锁成功时签发的 Fencing Token，严格单调递增。
     * 后续对受保护资源的每次写入都必须携带它，由存储侧做防脑裂校验。
     */
    long fencingToken();

    /** 本次授予的租约时长（毫秒）。 */
    long leaseMillis();

    /**
     * 本地视角的租约是否仍然有效。Watchdog 续期失败（锁被别人抢走）后置为 false。
     */
    boolean valid();

    /**
     * 释放锁并停止 Watchdog。
     *
     * @return true=成功删除自己持有的锁；false=自己已不是持有者（租约过期被抢走），
     *         此时不会误删新持有者的锁
     */
    boolean unlock();

    /**
     * 停止后台自动续期。正常业务无需调用；主要用于模拟 GC 假死等测试场景，
     * 或需要手动控制租约生命周期的高级用法。
     */
    void stopAutoRenew();

    @Override
    default void close() {
        unlock();
    }
}
