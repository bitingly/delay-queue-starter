# delay-queue-spring-boot-starter

[![JitPack](https://jitpack.io/v/bitingly/delay-queue-starter.svg)](https://jitpack.io/#bitingly/delay-queue-starter)
![Java](https://img.shields.io/badge/Java-17-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.x-green)
![License](https://img.shields.io/badge/License-MIT-blue)
![Tests](https://img.shields.io/badge/tests-15%20passing-brightgreen)

> 基于 Redis ZSet 的延迟任务队列 Spring Boot Starter：一行依赖 + 一个处理器 Bean，在不引入 MQ 的前提下做延迟任务。

本库抽取自一个体检预约系统的订单超时关闭实现（个人项目，已开源），保留了那套实现真正踩过坑的部分：
**租约领取**、**租约校验的 ACK**、**至少一次投递的幂等契约**，以及**Redis 故障时不含糊的行为**。
业务代码（订单表、状态机、扫表兜底）没有带出来，仓库里只有通用的队列能力。

- Java 17 / Spring Boot 3.x / Redis 5+
- 只依赖 `spring-boot-starter-data-redis`，没有 Lombok、没有额外中间件、没有 testcontainers
- 单测全部用 Mockito 模拟 Redis，`mvn test` 不需要真实 Redis

---

## 特性

| 能力 | 说明 |
| --- | --- |
| 租约式领取 | 领取时把 score 改为 `now + lease`（Redis 服务端时间）。进程被 kill 后租约到期，任务会被其他实例重新领取，**不会丢** |
| 租约校验 ACK | ACK 比对自己那次租约的 deadline，旧持有者的迟到 ACK 不会删掉别人重新领取的任务 |
| 至少一次投递 | 崩溃、租约过期、处理器异常都会导致重试，因此 `handle` 必须幂等 |
| 失败重试 | 处理器抛异常时不 ACK，把 score 改回**原到期时间**，下一轮重新领取并记 WARN |
| Redis 时间基准 | 到期判断、租约截止时间都由 `redis.call('TIME')` 计算，多机时钟漂移不影响领取 |
| 自动配置 | 有 `StringRedisTemplate` 且实现了 `DelayTaskHandler` 才启动消费线程；只提交任务的实例零轮询 |
| 可观测 | `size()` / `contains()` / `metrics()`；ACK 失败、处理器异常、Redis 故障都有明确日志 |

---

## 任务生命周期

```mermaid
stateDiagram-v2
    [*] --> Pending: submit / submitAt 写入 ZSet(score = 到期毫秒)
    Pending --> Claimed: score 已到期, CLAIM 把 score 改成 now + lease
    Claimed --> Gone: ACK 且 score 仍等于本次 lease → ZREM
    Claimed --> Pending: 租约到期(持有者进程崩溃), score 再次 ≤ now
    Claimed --> Pending: handle 抛异常, REQUEUE 改回原到期时间
    Pending --> [*]: cancel
```

图中两条回到 `Pending` 的边，就是这个库和"取走即删"实现的全部区别：
**崩溃可恢复**、**失败可重试**，而任务不会被悄悄吞掉。

---

## 快速开始（三步）

### 1. 加依赖

JitPack（GitHub 仓库发布后）：

```gradle
repositories {
    maven { url = uri("https://jitpack.io") }
}

dependencies {
    implementation("com.github.bitingly:delay-queue-starter:v0.1.0")
}
```

> 坐标规则：`group = com.github.<GitHub 用户名>`、`artifact = 仓库名`、`version = tag`。
> 把仓库地址贴到 <https://jitpack.io> 的 Look up 里，页面会给出可以直接复制的坐标。

Maven：

```xml
<repositories>
    <repository>
        <id>jitpack.io</id>
        <url>https://jitpack.io</url>
    </repository>
</repositories>

<dependency>
    <groupId>com.github.bitingly</groupId>
    <artifactId>delay-queue-starter</artifactId>
    <version>v0.1.0</version>
</dependency>
```

或者先 `mvn install` 到本地仓库，再用 Maven 坐标（注意 artifactId 是 pom 里的那个）：

```xml
<dependency>
    <groupId>io.github.bitingly</groupId>
    <artifactId>delay-queue-spring-boot-starter</artifactId>
    <version>0.1.0</version>
</dependency>
```

### 2. 配置

```yaml
delay:
  queue:
    key: my:delay:queue        # 不同业务用不同 key
    poll-interval: 1s
    batch-size: 100
    lease: 60s                 # 租约时长，必须 > 单批处理最坏耗时
```

所有配置项都有默认值，不配也能跑（`key=delay:queue`，1s 轮询，每轮 100 条，租约 60s）。

### 3. 实现处理器

```java
@Component
class OrderTimeoutHandler implements DelayTaskHandler {

    @Override
    public void handle(String member) {
        // member 就是提交时用的任务标识，例如订单号
        // 至少一次投递，这里必须幂等：先判断"还需不需要处理"
        int rows = jdbc.update(
                "update orders set status = 'CLOSED' where order_no = ? and status = 'PENDING'", member);
        if (rows == 0) {
            // 已支付/已关闭/已被别的实例处理过，直接返回
            return;
        }
    }
}
```

### 提交 / 取消 / 查询

```java
@Service
public class OrderService {

    private final DelayQueue delayQueue;

    public OrderService(DelayQueue delayQueue) {
        this.delayQueue = delayQueue;
    }

    /** 下单：30 分钟后如果还没支付就关单 */
    public void onOrderCreated(String orderNo) {
        delayQueue.submit(orderNo, Duration.ofMinutes(30));
    }

    /** 支付成功：不再需要关单 */
    public void onOrderPaid(String orderNo) {
        delayQueue.cancel(orderNo);
    }

    public long pending() {
        return delayQueue.size();
    }
}
```

到这里就结束了：没有 XML、没有 `@EnableScheduling`、没有队列声明、没有额外的消费者容器。

---

## 对外 API

```java
public interface DelayQueue {
    void submit(String member, Duration delay);      // 到期时间 = 当前时间 + delay
    void submitAt(String member, Instant dueAt);     // 绝对时间
    boolean cancel(String member);                   // true = 确实删除了成员
    long size();                                     // ZSet 成员数（含处理中的）
    boolean contains(String member);                 // 是否还在队列里（未 ACK）
    Metrics metrics();                               // 本实例累计计数
}
```

`submit` 重复提交同一个 `member` 会**覆盖**旧到期时间（`ZADD` 语义），方便重新排期；
如果你的业务要求"重复提交不能延长超时"，提交前先 `contains` 判断，或由业务保证只提交一次。

`Metrics` 的字段（本 JVM 实例启动以来累计，不持久化，重启归零）：

| 字段 | 含义 |
| --- | --- |
| `submitted` | 成功写入的任务数 |
| `claimed` | 领取到的任务数（含重试） |
| `acknowledged` | 成功 ACK 的任务数 |
| `requeued` | 处理器失败后成功改回原到期时间的任务数 |
| `failed` | 处理器抛异常的次数 |
| `leaseLost` | ACK / 重排被拒绝的次数（租约已失效，任务已被其他消费者重新领取） |

处理器的唯一契约：

```java
@FunctionalInterface
public interface DelayTaskHandler {
    void handle(String member);   // 必须幂等；耗时 < lease；抛异常 = 下一轮重试
}
```

---

## 配置项

| 配置 | 默认值 | 说明 |
| --- | --- | --- |
| `delay.queue.key` | `delay:queue` | 队列的 Redis ZSet key。不同业务、不同环境要用不同 key |
| `delay.queue.poll-interval` | `1s` | 轮询间隔，同时是延迟精度。不建议小于 100ms |
| `delay.queue.batch-size` | `100` | 每轮最多领取的任务数 |
| `delay.queue.lease` | `60s` | 租约时长，必须大于单批任务的最坏处理耗时，否则会被重复领取 |

配置在启动时校验：`key` 不能为空、间隔/批量/租约必须为正数，填错会直接启动失败并给出具体字段。

---

## 和常见方案的取舍

| 方案 | 延迟精度 | 崩溃后任务 | 运维成本 | 适合 |
| --- | --- | --- | --- | --- |
| **本库（ZSet + 租约）** | ≈ 轮询间隔（默认 1s） | **不丢**，租约到期被重领 | 只要 Redis | 万级以内、单/少量实例、不想到引入 MQ |
| ZSet"取走即删" | 同上 | **丢**（删了没处理） | 只要 Redis | 允许丢任务的场景（极少） |
| 定时扫表（每分钟扫一次到期数据） | 差（分钟级），且随数据量变慢 | 不丢 | 只要 DB | 精度要求低、数据量小 |
| MQ 延迟消息（RabbitMQ / RocketMQ） | 好 | 不丢（有重投） | **要维护 MQ** | 十万级以上、需要多消费组/死信/顺序 |
| JDK `DelayQueue` | 好 | **丢**（进程内存） | 无 | 单实例、允许重启即丢 |

> 一句话：**不想为延迟任务引入 MQ，又要"崩了不丢"，就用这个库。**

---

## 设计说明

### 1. 为什么不用 MQ

延迟任务只有几十到几万条，且不想为它承担 Kafka / RabbitMQ 的部署、监控、升级、磁盘和连接成本时，
一个 ZSet 就够了：

- 写入 `ZADD key score member`，`score = 到期毫秒`；
- 领取 `ZRANGEBYSCORE key -inf now`，天然按到期时间排序；
- 删除 `ZREM`，取消就是一次删除。

单 key 操作是 `O(log N)`，几万条任务的内存开销在几 MB 量级，和引入一套 MQ 完全不是一个量级。

**不适合**的场景：

- **百万级以上**：单 key 会变成热 key，`ZRANGEBYSCORE` 每轮都要扫到期区间，内存和 CPU 都不划算；
- **需要严格顺序**：ZSet 只按 score 排序，同一 score 内按 member 字典序，不保证提交顺序；
- **需要多消费组/广播**：一个 member 只会被一个消费者领到，做不了"每个服务都收到一份"；
- **需要死信队列、堆积监控、消息重放**：这些是 MQ 的强项，本库没有（见"已知限制"）。

需要上面这些能力时，请直接上 MQ 的延迟消息（RocketMQ 延迟消息、RabbitMQ 死信 + TTL、Kafka + 调度器），不要用 ZSet 硬扛。

### 2. 为什么不"取走即删"

"取走即删"的写法是：`ZREM` 成功 → 处理业务 → 结束。问题是进程在**已删除、还没处理**之间被 kill 时，
任务既不在 Redis 里，业务也没做，**永久丢失**，只能靠扫表兜底。

本库的写法是"**租约领取**"：领取时用 Lua 原子地做两件事——读出到期成员，把它们的 score 改成
`now + lease`（Redis 的 `TIME`）。任务仍然在 ZSet 里，只是"下次可见时间"变成了租约截止时间：

```
到期任务         score = 原到期时间
    │  claim（Lua，原子）
    ▼
租约中           score = now + lease
    │  handle 成功 → ACK（校验 score 后 ZREM，任务结束）
    │  进程崩溃/超时 → 什么都不做，租约到期后 score < now，被任何实例重新领取
    ▼
重试             直到 ACK 成功
```

代价是：**同一个任务可能被执行多次**（至少一次语义）。这就是下面第 3 点的原因。

### 2.1 一次领取的完整时序（含崩溃恢复）

```mermaid
sequenceDiagram
    autonumber
    participant A as 实例 A
    participant R as Redis (ZSet)
    participant B as 实例 B

    A->>R: CLAIM (batchSize)
    Note over R: 用 redis.call('TIME') 取服务端时间<br/>取 score ≤ now 的成员<br/>把它们的 score 改成 now + lease
    R-->>A: [{deadline, member, 原dueAt}, ...]
    Note over A: 处理业务(这里可能被 kill -9)
    alt 处理成功
        A->>R: ACK(member, 本次 deadline)
        R-->>A: 1 (ZREM,任务消失)
    else 实例 A 在处理中被 kill -9
        Note over R: score 停在 now+lease,到期后成员再次"可见"
        B->>R: CLAIM
        R-->>B: 同一个 member (新的 deadline2)
        B->>R: ACK(member, deadline2)
        R-->>B: 1
        Note over A: A 恢复后拿旧 deadline 发 ACK → 返回 0<br/>不会把 B 正在处理的任务删掉
    end
```

关键点：**"领取"不是删除，而是一次带时限的占用**；ACK 必须证明"我还是这次占用的持有者"，
校验依据就是那条 score 里的 lease deadline。

### 3. ACK 校验：防止旧持有者删掉别人的任务

如果 ACK 只是 `ZREM`，会出现这样一个 bug：消费者 A 领取任务后卡住（GC、网络、慢 SQL），
租约过期，消费者 B 重新领取并开始处理；此时 A 恢复过来执行 ACK，直接把任务删了——B 处理到一半的任务"凭空消失"，
如果 B 随后失败，就再也没人重试了。

所以 ACK 是带校验的 Lua：

```lua
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if score and tonumber(score) == tonumber(ARGV[2]) then
    return redis.call('ZREM', KEYS[1], ARGV[1])
end
return 0
```

`ARGV[2]` 是**本次领取**写入的 `leaseDeadline`。只有 score 仍然是自己的租约截止时间才允许删除；
被别人重新领取后 score 已经变了，旧 ACK 返回 0，本库记一条 WARN 并累加 `leaseLost` 指标。

处理器抛异常时的"改回原到期时间"同样做这个校验，避免覆盖别人刚建立的租约。

> 严格说，领取时返回的 `dueAt` 是"这次领取前该成员记录的时间"：正常情况下是原到期时间；
> 如果是崩溃恢复（上一个持有者的租约过期），它就是那个租约截止时间——同样已经是过去时间，
> 所以改回去之后下一轮立刻会重试，语义不变。

### 4. 至少一次：`handle` 必须幂等

可能重复执行的所有原因：

1. 进程崩溃 / 重启：租约到期后重新领取；
2. 处理耗时超过 `lease`：其他实例重新领取；
3. 处理器抛异常：不 ACK，改回原到期时间，下一轮重试。

所以处理逻辑要能承受"同一 member 进来两次"。三种常见写法：

**（1）状态条件更新**（最常用，业务状态本身就是幂等键）

```sql
UPDATE orders SET status = 'CLOSED'
 WHERE order_no = ? AND status = 'PENDING'
```

受影响行数为 0 说明已经被处理过（或已支付），直接返回即可。

**（2）唯一键 / 去重表**

```sql
INSERT INTO delay_task_log(task_id) VALUES (?)   -- task_id 上有唯一索引
```

捕获 `DuplicateKeyException` 视为"已处理"，直接返回。

**（3）幂等表 / Redis SETNX**

```java
Boolean first = redis.opsForValue().setIfAbsent("idempotent:" + member, "1", Duration.ofDays(1));
if (!Boolean.TRUE.equals(first)) {
    return;   // 已经处理过
}
```

注意：`cancel()` 只能删除**还没被领取**的任务。如果任务已经进入处理流程，取消无法中断它，
所以处理器必须自己再判断一次业务状态（例如"订单已支付就直接返回"），这也是幂等设计的一部分。

### 5. 时钟：为什么领取用 Redis 的 `TIME`

领取脚本第一行就是：

```lua
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
```

到期判断（`ZRANGEBYSCORE -inf now`）和租约截止时间（`now + lease`）都用 Redis 服务端的时间。
多台应用服务器时钟不一致时，**不会**出现"A 认为没到期、B 认为到期"的双领问题。

提交时 `submit(duration)` 仍然需要应用时钟来换算绝对时间（`submitAt` 本来就是调用方给的绝对时间），
所以时钟漂移只会让任务**实际触发时刻**偏移同样的时长，不会造成任务丢失或重复领取。
建议生产环境开启 NTP；需要严格基准时用 `submitAt` 传业务时间。

### 6. 轮询间隔与延迟精度

到期任务在 `[dueAt, dueAt + poll-interval]` 之间被领取，再叠加一轮处理耗时。
默认 `poll-interval = 1s`，也就是**延迟精度约等于轮询间隔**（最坏 1s + 处理耗时）。

- 想更准就调小间隔，但每轮都是一次 Redis 往返，不建议低于 100ms；
- 同一时刻大量任务到期时，`batch-size` 决定单轮处理上限，剩下的按轮询间隔分批处理；
- `lease` 要和 `batch-size` 一起调：一批 100 条、每条 500ms，就需要租约 > 50s。

### 7. 和 JDK `DelayQueue` 的区别

| | `java.util.concurrent.DelayQueue` | 本库 |
| --- | --- | --- |
| 存储 | JVM 堆内存 | Redis ZSet（多实例共享） |
| 重启 | 任务全丢 | 任务保留 |
| 多实例 | 每个实例各有一份，会重复执行 | 租约保证同一时刻只有一个实例处理 |
| 依赖 | 无 | Redis |
| 适用 | 单体内、允许丢、任务量小 | 多实例、不能丢、任务量中等 |

### 8. Redis 异常时的行为

| 场景 | 行为 |
| --- | --- |
| `submit` / `submitAt` / `cancel` / `size` / `contains` 失败 | 抛出 `DelayQueueException`（保留原始异常为 cause），调用方决定降级 |
| 后台 `claimDue` 失败 | 不抛异常；首次记 WARN，持续故障只记 DEBUG，恢复时记 INFO；下一轮自动重试，任务仍在 ZSet 中 |
| 后台 ACK 失败（Redis 异常） | 不抛异常；任务租约到期后被重新领取，可能重复执行（至少一次） |
| ACK 被拒绝（Lua 返回 0） | WARN + `leaseLost` 指标；本次不删除任务 |
| 处理器抛异常 | 不 ACK，改回原到期时间，WARN；下一轮重试，没有重试次数上限 |
| Redis 数据丢失（未持久化 / 被清空） | 任务丢失。本库不做 DB 兜底；需要时业务侧自己加定时扫表补偿 |

为什么读写 API 选择"抛异常"而不是静默降级：通用库没有业务侧的兜底数据源，
静默失败等于悄悄丢任务，调用方必须知道。如果你的系统另有兜底（例如定时扫表），
可以自行 `try/catch` 降级——这也是一些生产项目的做法。

### 9. 为什么自带调度线程，而不是 `@Scheduled`

- 用 `@Scheduled` 要求使用者加 `@EnableScheduling`，这是**改全局配置**，可能和业务自己的调度冲突；
  库不应该有这种副作用。
- 自建单线程 `ScheduledExecutorService` + `SmartLifecycle`：随 Spring 上下文启动/停止，
  关闭时优雅收尾，也不会因为某次任务抛异常而永久停掉调度（轮询方法兜住了所有 `Throwable`）。
- 单线程保证**同一实例**不会并发处理同一批任务；**多实例**之间的并发由租约保证，不靠线程数。
- 没有 `DelayTaskHandler` Bean 时根本不创建消费线程，纯生产者实例（例如 Web 层）不会空转 Redis。

---

## 部署建议

- **一个业务一个 key**：不同业务、不同环境（dev/test/prod）不要共用 key。
- **想要"只在 worker 实例消费"**：只在 worker 应用里注册 `DelayTaskHandler` Bean。
  自动配置只在存在该 Bean 时启动消费线程。
- **多实例随便部署**：所有实例都轮询也没问题，租约保证同一任务同一时刻只被一个实例处理。
- **`lease` 是核心参数**：必须大于单批任务的最坏处理耗时；启动时如果 `lease <= poll-interval` 会打 WARN。
- **处理器要快**：长任务丢给业务线程池后快速返回，不要让轮询线程卡住。
- **监控 `leaseLost` 和 `failed`**：前者说明租约太短或处理太慢，后者说明业务在持续失败。

---

## 可观测性

- 日志：启动/停止（INFO）、Redis 故障（首次 WARN，之后 DEBUG，恢复 INFO）、ACK 被拒绝（WARN）、
  处理器异常（WARN，带 member 和原到期时间）。
- 指标：`delayQueue.metrics()` 的六个计数器，可以自己注册到 Micrometer（用 Gauge 读取累计值，避免重复累加）：

```java
Gauge.builder("delay_queue_pending", delayQueue, q -> q.size()).register(registry);
Gauge.builder("delay_queue_failed", delayQueue, q -> q.metrics().failed()).register(registry);
Gauge.builder("delay_queue_lease_lost", delayQueue, q -> q.metrics().leaseLost()).register(registry);
```

- 队列长度：`delayQueue.size()`（注意包含处理中的任务）。

---

## 构建与测试

```bash
# 单测（Mockito 模拟 Redis，不需要真实 Redis）
mvn -o -q test

# 打包
mvn -o -q package -DskipTests

# 安装到本地仓库（io.github.bitingly:delay-queue-spring-boot-starter:0.1.0）
mvn -o -q install -DskipTests
```

测试覆盖：提交写入 score、`claimDue` 解析 member/score 并构造带 `leaseDeadline` 的 Claim、
ACK 校验租约 + 被拒时 WARN、处理器异常改回原到期时间、取消删除成员、空批次不触发处理器、
自动配置装配、Redis 故障降级。

---

## 发布到 JitPack

仓库已经有一个初始提交（`feat: 抽取 Redis ZSet 延迟任务队列 Starter`），发布时只需要建远端、打 tag、推送：

```bash
git branch -M main
git tag -a v0.1.0 -m "v0.1.0"
git remote add origin https://github.com/bitingly/delay-queue-starter.git
git push -u origin main
git push origin v0.1.0
```

然后在 <https://jitpack.io> 输入仓库地址 → Look up → 选择 `v0.1.0` → Get it，页面会给出依赖坐标
（`com.github.bitingly:delay-queue-starter:v0.1.0`）。
仓库里的 `jitpack.yml` 指定了 JDK 17，因为 JitPack 默认用 JDK 8 构建。

---

## 已知限制

- **单 key 建议 10 万条以内**：再多请分片（多个 key + 多个消费者）或换 MQ。
- **没有重试次数上限 / 死信队列**：毒丸任务会按轮询间隔一直重试，处理器需要自己识别并"消化"永久失败。
- **取消无法中断已领取的任务**：处理器必须靠业务状态判断是否还需要处理。
- **Redis 数据丢失 = 任务丢失**：需要强可靠时请配合业务扫表兜底或 MQ。
- **`size()` 包含处理中的任务**，不能直接当作"待处理数"。
- 单实例只有一个消费线程：吞吐上限由 `batch-size / poll-interval` 和单条处理耗时决定。

---

## 兼容性

- Java 17+
- Spring Boot 3.x（`AutoConfiguration.imports` 自动装配）
- Redis 5.0+（只用了 `ZADD` / `ZSCORE` / `ZREM` / `ZRANGEBYSCORE` / `TIME` / Lua）
- Lettuce 或 Jedis 均可，本库只依赖 `StringRedisTemplate`
- **依赖范围**：`spring-boot-starter-data-redis` 是 compile 依赖（starter 自带，所以"一行依赖"才真的是一行）。
  如果应用已经用别的方式接入了 Redis，或想排除默认客户端，可以 `exclude` 它，再自己提供 `StringRedisTemplate`。

## License

[MIT](LICENSE)
