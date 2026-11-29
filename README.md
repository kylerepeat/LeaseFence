# LeaseFence

基于 **Redis + Lua + Fencing Token** 的分布式租约锁组件（Java 17），解决 `SET NX` 分布式锁在
**长时间 GC / 网络抖动导致租约过期、旧持有者苏醒后覆盖新数据**的脑裂问题，闭环包含：

1. 核心加锁 / 续期 / 解锁全部由 **Lua 脚本原子执行**；
2. 每次成功加锁签发**严格单调递增的 Fencing Token**，计数器与锁生命周期分离，解锁不清零；
3. 客户端 **Watchdog 后台自动续期**，续期 / 解锁均校验持有者身份，拒绝误删别人的锁；
4. 多客户端按 **FIFO 公平排队**，通过 Redis **Pub/Sub 唤醒队头**，不靠死循环轮询；
5. 存储侧按资源 Key 记录见过的最大 Token，**过期 Token 的写入直接拒绝**，兜住脑裂。

---

## 1. 快速开始

### 1.1 启动 Redis（Docker Compose）

```bash
docker compose up -d
docker compose ps        # healthcheck 变 healthy 即可
```

> 没有 Docker 时，任意 Redis 5.0+ 实例均可，测试支持 `-Dredis.host=... -Dredis.port=...` 覆盖。
>
> **Windows 无 Docker 的备选（本工程实测路径）**：下载社区维护的便携版
> [tporadowski/redis 5.0.14.1](https://github.com/tporadowski/redis/releases)（zip 免安装），
> 解压到工程外独立目录后 `redis-server.exe` 直接起一个 6379 实例即可；本组件 Lua 只用到
> `ZADD NX` / `ZRANGE` / `ZREMRANGEBYSCORE` 等基础命令，Redis 5.0 完全兼容。

### 1.2 跑测试

```bash
mvn test
```

预期 5 个测试类全部通过（Redis 不可达时，3 个集成测试会被 JUnit Assumption 跳过，
2 个纯单元测试照常执行）。

### 1.3 代码中使用

```java
// 存储侧：生产环境把同样的 compare-and-reject 逻辑下沉到数据库乐观锁
FencingStorage storage = new InMemoryFencingStorage();

try (LeaseFenceClient client = new LeaseFenceClient("localhost", 6379)) {
    // 租约 30 秒；业务没跑完 Watchdog 会自动续期
    try (LockLease lease = client.lock("order:42", Duration.ofSeconds(30))) {
        // 每次写入必须带上 Fencing Token
        storage.write("order:42", payload, lease.fencingToken());
    } // close() 自动解锁，身份不匹配时不会误删
}
```

可选：把存储层作为独立 HTTP 服务启动（JDK 自带 HttpServer，零额外依赖）：

```bash
mvn compile exec:java -Dexec.mainClass=com.leasefence.storage.HttpFencingStorageServer
# POST /write?key=k&token=3   （body 为写入内容，过期 token 返回 409）
# GET  /read?key=k
# GET  /token?key=k
```

---

## 2. 工程结构

```
src/main/java/com/leasefence
├── lock
│   ├── LockScripts.java          # 4 个 Lua 脚本（acquire/renew/unlock/cancelWait）
│   ├── LeaseFenceClient.java     # 锁客户端：公平排队 + Watchdog + Pub/Sub 唤醒
│   ├── LockLease.java            # 租约句柄（AutoCloseable，暴露 fencingToken）
│   ├── LockException.java
│   └── LockLostException.java
└── storage
    ├── FencingStorage.java               # 存储抽象：write 必须带 token
    ├── InMemoryFencingStorage.java       # 内存实现（ConcurrentHashMap 原子校验）
    ├── HttpFencingStorageServer.java     # 可选的独立 HTTP 存储服务
    └── FencingViolationException.java
src/test/java/com/leasefence
├── AbstractRedisTest.java                 # 真实 Redis 集成测试基类
├── lock/WatchdogRenewalTest.java          # 场景① 3s 租约 + 8s 业务不丢锁
├── lock/FairQueueTest.java                # 场景② 3 客户端 FIFO + token 严格递增
├── lock/SplitBrainFencingTest.java        # 场景③ 脑裂：旧 token 写入被存储拒绝
├── storage/InMemoryFencingStorageTest.java
└── storage/HttpFencingStorageServerTest.java
docker-compose.yml
```

---

## 3. Redis Key 与 Lua 脚本设计

同一把锁的所有 key 都带 hash tag（`{锁名}`），保证 Redis Cluster 下落在同一 slot，
Lua 才能跨 key 原子操作：

| Key | 类型 | 作用 |
|---|---|---|
| `{name}` | Hash | 锁本身：`owner` / `fencingToken` / `acquiredAt`，带 PEXPIRE 租约 |
| `{name}:fencing:counter` | String | **全局单调计数器，INCR 只增不减，解锁/过期都不清零** |
| `{name}:waiters` | ZSET | 公平队列，member=ownerId，score=入队时间+等待超时（清理僵尸等待者） |
| 频道 `{name}:ch` | Pub/Sub | 解锁 / 放弃排队时唤醒队头 |

四个脚本的职责：

- **ACQUIRE**：原子完成「清理过期等待者 → 判断锁空闲且自己是队头 → INCR 计数器签发 token
  并写锁 Hash + PEXPIRE；否则 NX 入队保留首次位置」。返回 `{1,token,lease}` 或 `{0,0,pttl}`。
- **RENEW**：锁不存在或 `owner` 不匹配一律返回 0，Watchdog 据此判定锁丢失。
- **UNLOCK**：先比对 `owner` 再 DEL，旧持有者苏醒后解锁只会得到 0，**不会误删新持有者的锁**；
  无论是否删成功都 PUBLISH，避免锁因过期消失时队头无人唤醒。
- **CANCEL_WAIT**：排队超时 / 异常时把自己移出队列。

### 为什么只有锁还不够，还要 Fencing Token？

锁的租约保护的是“客户端**以为**自己持锁”的时间段；GC 假死超过租约后，锁会被合法地授予别人，
旧客户端苏醒时对此一无所知。Fencing Token 把单调版本号一路带到存储层：
存储只接受比当前版本更大的写入，于是旧持有者的任何迟到写都会被数据面拒绝——
这是 Google Chubby / Kleppmann 给出的标准防脑裂方案。

---

## 4. 关键机制说明

### Watchdog 自动续期

拿锁成功后，守护线程按 `lease / 3` 周期执行 RENEW（3s 租约 → 每 1s 续一次，留两次容错）。
单次网络异常不立即判死、下个周期重试；一旦 RENEW 返回身份不匹配，立即停止续期并把租约标记为失效。
需要模拟 GC 假死时调用 `lease.stopAutoRenew()`，租约将自然到期。

### 公平排队与唤醒

客户端**先订阅频道再执行 ACQUIRE**，杜绝“入队成功但错过唤醒”的竞态；等待实现用
`wait/notify + 消息序号`，唤醒消息在任何时刻到达都不会丢。正常路径完全事件驱动；
`PTTL + 200ms` 的超时睡眠只是 Pub/Sub 消息丢失时的兜底，不是轮询。
ZSET 以 `NX` 入队，重试保留首次位置，保证 FIFO；score 到期的僵尸等待者会在每次 ACQUIRE 时被清理，
不会永久堵死队头。

### 测试场景与实测耗时

| 测试 | 验证点 | 大致耗时 |
|---|---|---|
| `WatchdogRenewalTest` | 3s 租约、业务 8s，锁不丢、TTL 持续刷新、owner 不变 | ~9s |
| `FairQueueTest` | B/C 依次入队，解锁后 2s 内被唤醒，token = 1/2/3 严格递增，计数器解锁后留存 | ~1s |
| `SplitBrainFencingTest` | A 停续期 → 过期 → B 拿 token 2 写入 → A 持 token 1 写入被拒，数据保持 B；A 解锁不误删 B | ~5s |

---

## 5. 生产落地注意事项

1. **存储侧校验是闭环的必要一环**。内存实现仅用于演示/测试，真实系统应落到数据库，例如：
   `UPDATE t SET value=?, fencing_token=? WHERE id=? AND fencing_token < ?`，影响行数为 0 即拒绝。
2. 当前实现为**非重入**独占锁；需要重入可在锁 Hash 中增加重入计数，但 token 仍应每次新签发。
3. 脚本通过 `EVAL` 每次发送（实现简单、无 EVALSHA 缓存竞态）；超高 QPS 场景可换
   `EVALSHA + NOSCRIPT 回退`，脚本内容不变。
4. Pub/Sub 消息不持久化，依赖 PTTL 超时兜底；若要求等待者绝不漏掉唤醒，可换 Redis Stream 或 Keyspace Notifications。
5. Redis 宕机属于可用性问题而非脑裂问题：要求强一致时应使用多数派的 Redis（或 etcd/ZooKeeper），
   Fencing 机制保证的是“锁被重新授予后旧写不会污染数据”。
