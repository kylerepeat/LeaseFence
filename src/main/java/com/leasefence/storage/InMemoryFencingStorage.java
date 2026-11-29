package com.leasefence.storage;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 进程内内存版 Fencing 存储，{@link ConcurrentHashMap#compute} 保证
 * 同一资源 Key 上“比较 token → 写入”的原子性，可直接作为存储层模块在单测/单进程中使用。
 *
 * <p>生产环境应把同样的 compare-and-reject 逻辑下沉到真正的数据库
 * （例如带 version 列的乐观锁 UPDATE ... WHERE fencing_token &gt; ?）。
 */
public final class InMemoryFencingStorage implements FencingStorage {

    private record Entry(String value, long token) {
    }

    private final ConcurrentHashMap<String, Entry> data = new ConcurrentHashMap<>();

    @Override
    public void write(String resourceKey, String value, long fencingToken) {
        if (fencingToken <= 0) {
            throw new IllegalArgumentException("fencingToken 必须为正数");
        }
        data.compute(resourceKey, (k, existing) -> {
            if (existing != null && fencingToken <= existing.token()) {
                // 抛出的 RuntimeException 会透传出 compute，映射保持不变
                throw new FencingViolationException(resourceKey, fencingToken, existing.token());
            }
            return new Entry(value, fencingToken);
        });
    }

    @Override
    public Optional<String> read(String resourceKey) {
        return Optional.ofNullable(data.get(resourceKey)).map(Entry::value);
    }

    @Override
    public long currentToken(String resourceKey) {
        Entry entry = data.get(resourceKey);
        return entry == null ? 0L : entry.token();
    }
}
