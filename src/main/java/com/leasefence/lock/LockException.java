package com.leasefence.lock;

/**
 * 锁组件运行期异常基类（Redis 通信失败、订阅超时、等待期间被中断等）。
 */
public class LockException extends RuntimeException {

    public LockException(String message) {
        super(message);
    }

    public LockException(String message, Throwable cause) {
        super(message, cause);
    }
}
