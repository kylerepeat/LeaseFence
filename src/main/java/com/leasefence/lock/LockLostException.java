package com.leasefence.lock;

/**
 * 租约已经丢失：Watchdog 续期时发现锁不存在或持有者已不是自己
 * （典型场景：长时间 GC / 网络分区导致租约过期，锁被其他节点拿走）。
 */
public class LockLostException extends LockException {

    public LockLostException(String message) {
        super(message);
    }
}
