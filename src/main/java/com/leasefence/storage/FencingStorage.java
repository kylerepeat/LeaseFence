package com.leasefence.storage;

import java.util.Optional;

/**
 * 带 Fencing Token 版本校验的存储抽象——防脑裂闭环的最后一道防线。
 *
 * <p>约定：每次写入必须携带加锁时拿到的 Fencing Token。存储侧按资源 Key
 * 记录“见过的最大 token”，小于该值的写入一律拒绝（旧持有者在 GC 假死/网络分区
 * 苏醒后带着过期 token 来写，会被直接拦下）。
 *
 * <p>即使分布式锁因为租约过期发生了重新授予，数据面也不会被旧持有者覆盖。
 */
public interface FencingStorage {

    /**
     * 带版本号的条件写入。
     *
     * @param resourceKey 资源 Key
     * @param value       待写入内容
     * @param fencingToken 本次写持有的 Fencing Token（来自 {@code LockLease.fencingToken()}）
     * @throws FencingViolationException token 不大于该资源已接受的最大 token 时拒绝
     */
    void write(String resourceKey, String value, long fencingToken);

    /** 读取当前值（未写入过为空）。 */
    Optional<String> read(String resourceKey);

    /** 该资源已接受的最大 Fencing Token，未写入过为 0。 */
    long currentToken(String resourceKey);
}
