package com.leasefence.storage;

/**
 * 写入携带的 Fencing Token 已过期（小于该资源已见过的最大 token），
 * 说明写入方是脑裂场景下的旧持有者，写入被拒绝。
 */
public class FencingViolationException extends RuntimeException {

    private final String resourceKey;
    private final long rejectedToken;
    private final long currentToken;

    public FencingViolationException(String resourceKey, long rejectedToken, long currentToken) {
        super(String.format(
                "Fencing 校验失败: resource=%s 拒绝过期 token=%d，当前已接受的最大 token=%d",
                resourceKey, rejectedToken, currentToken));
        this.resourceKey = resourceKey;
        this.rejectedToken = rejectedToken;
        this.currentToken = currentToken;
    }

    public String resourceKey() {
        return resourceKey;
    }

    public long rejectedToken() {
        return rejectedToken;
    }

    public long currentToken() {
        return currentToken;
    }
}
