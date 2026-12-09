package io.github.bitingly.delayqueue.internal;

import io.github.bitingly.delayqueue.DelayQueue;
import io.github.bitingly.delayqueue.DelayQueueException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@link DelayQueue} 的 Redis ZSet 实现。
 *
 * <p>ZSet 的 score 不是"任务创建时间"，而是<b>任务的可见时间</b>（毫秒时间戳）：
 * <ul>
 *   <li>还没到期：score = 到期时刻；</li>
 *   <li>已被某个消费者领取：score = 领取时刻 + 租约时长（本类的 lease deadline）。</li>
 * </ul>
 *
 * <p>领取用 Lua 完成"读出到期成员 + 改写 score"两个动作，进程在任何时刻崩溃，
 * 任务要么还在队列里（score 是到期时间，下一轮会被重新捞到），
 * 要么带着一个未来时间的 score（租约），租约到期后同样会被重新捞到，因此任务不会丢。
 *
 * <p>到期判断和租约截止时间都由 {@code redis.call('TIME')} 计算，不依赖应用服务器时钟。
 */
public class RedisDelayQueue implements DelayQueue {

    private static final Logger log = LoggerFactory.getLogger(RedisDelayQueue.class);

    /**
     * 领取若干到期任务，并把它们的 score 改成本次租约的截止时间。
     *
     * <p>返回结构：{@code {leaseDeadline, member1, dueAt1, member2, dueAt2, ...}}，
     * 没有到期任务时返回空数组。把原始的 dueAt 一起返回，处理器失败时才能改回原到期时间。
     */
    static final RedisScript<List> CLAIM_SCRIPT = new DefaultRedisScript<>("""
            local t = redis.call('TIME')
            local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
            local deadline = string.format('%.0f', now + tonumber(ARGV[1]))
            local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', string.format('%.0f', now),
                    'WITHSCORES', 'LIMIT', 0, tonumber(ARGV[2]))
            if #due == 0 then
                return {}
            end
            local result = { deadline }
            for i = 1, #due, 2 do
                redis.call('ZADD', KEYS[1], deadline, due[i])
                table.insert(result, due[i])
                table.insert(result, due[i + 1])
            end
            return result
            """, List.class);

    /**
     * 确认完成：只有 score 仍等于本次租约的截止时间时才删除。
     *
     * <p>租约过期后任务会被别的消费者重新领取，score 会被改成别人的截止时间，
     * 此时旧持有者的 ACK 必须失败（返回 0），不能把别人正在处理的任务删掉。
     */
    static final RedisScript<Long> ACK_SCRIPT = new DefaultRedisScript<>("""
            local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
            if score and tonumber(score) == tonumber(ARGV[2]) then
                return redis.call('ZREM', KEYS[1], ARGV[1])
            end
            return 0
            """, Long.class);

    /**
     * 处理器失败后把任务改回原到期时间（不 ACK），下一轮会重新领取并重试。
     *
     * <p>同样要校验 score 仍是本次租约的截止时间，避免覆盖别人重新领取后的租约。
     */
    static final RedisScript<Long> REQUEUE_SCRIPT = new DefaultRedisScript<>("""
            local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
            if score and tonumber(score) == tonumber(ARGV[2]) then
                redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
                return 1
            end
            return 0
            """, Long.class);

    private final StringRedisTemplate redis;
    private final String key;
    private final long leaseMillis;

    private final AtomicLong submitted = new AtomicLong();
    private final AtomicLong claimed = new AtomicLong();
    private final AtomicLong acknowledged = new AtomicLong();
    private final AtomicLong requeued = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong leaseLost = new AtomicLong();

    /**
     * Redis 是否处于故障状态。用于把"每秒一条 WARN"的日志噪声压成"故障出现时一条 WARN、恢复时一条 INFO"。
     */
    private final AtomicBoolean degraded = new AtomicBoolean();

    public RedisDelayQueue(StringRedisTemplate redis, String key, long leaseMillis) {
        this.redis = Objects.requireNonNull(redis, "redis");
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("queue key 不能为空");
        }
        if (leaseMillis <= 0) {
            throw new IllegalArgumentException("leaseMillis 必须大于 0");
        }
        this.key = key;
        this.leaseMillis = leaseMillis;
    }

    /**
     * 一次领取的结果。
     *
     * @param member        任务标识
     * @param dueAt         领取前的可见时间（毫秒）：正常情况下就是原到期时间；崩溃恢复后是上一个持有者的
     *                      租约截止时间。两种情况都已经是过去时间，处理器失败时用它改回即可
     * @param leaseDeadline 本次租约的截止时间（毫秒，Redis 时钟），ACK 时用来校验
     */
    public record Claim(String member, long dueAt, long leaseDeadline) {

        public Claim {
            Objects.requireNonNull(member, "member");
        }
    }

    @Override
    public void submit(String member, Duration delay) {
        Objects.requireNonNull(delay, "delay");
        long dueAt = System.currentTimeMillis() + delay.toMillis();
        submitAt(member, Instant.ofEpochMilli(dueAt));
    }

    @Override
    public void submitAt(String member, Instant dueAt) {
        requireMember(member);
        Objects.requireNonNull(dueAt, "dueAt");
        try {
            redis.opsForZSet().add(key, member, dueAt.toEpochMilli());
            submitted.incrementAndGet();
            markRedisAvailable();
        } catch (RuntimeException e) {
            throw new DelayQueueException("延迟任务入队失败: key=" + key + ", member=" + member, e);
        }
    }

    @Override
    public boolean cancel(String member) {
        requireMember(member);
        try {
            Long removed = redis.opsForZSet().remove(key, member);
            markRedisAvailable();
            return removed != null && removed > 0;
        } catch (RuntimeException e) {
            throw new DelayQueueException("延迟任务取消失败: key=" + key + ", member=" + member, e);
        }
    }

    @Override
    public long size() {
        try {
            Long size = redis.opsForZSet().zCard(key);
            markRedisAvailable();
            return size == null ? 0L : size;
        } catch (RuntimeException e) {
            throw new DelayQueueException("查询延迟队列长度失败: key=" + key, e);
        }
    }

    @Override
    public boolean contains(String member) {
        requireMember(member);
        try {
            Double score = redis.opsForZSet().score(key, member);
            markRedisAvailable();
            return score != null;
        } catch (RuntimeException e) {
            throw new DelayQueueException("查询延迟任务失败: key=" + key + ", member=" + member, e);
        }
    }

    @Override
    public Metrics metrics() {
        return new Metrics(submitted.get(), claimed.get(), acknowledged.get(),
                requeued.get(), failed.get(), leaseLost.get());
    }

    /**
     * 领取最多 {@code batchSize} 个到期任务。
     *
     * <p>Redis 故障时<b>不抛异常</b>：记日志（首次 WARN，之后 DEBUG）并返回空列表，
     * 下一轮轮询自动重试；任务仍然在 ZSet 里，不会丢。
     */
    public List<Claim> claimDue(int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize 必须大于 0");
        }
        try {
            List<?> raw = redis.execute(CLAIM_SCRIPT, List.of(key),
                    Long.toString(leaseMillis), Integer.toString(batchSize));
            List<Claim> claims = parseClaims(raw);
            claimed.addAndGet(claims.size());
            markRedisAvailable();
            return claims;
        } catch (RuntimeException e) {
            onRedisFailure("claim", e);
            return List.of();
        }
    }

    /**
     * 确认任务处理完成。Lua 返回 0 说明租约已失效、任务已被其他消费者重新领取，
     * 此时只记 WARN 和指标，不抛异常（任务会被别人或自己再次处理，语义仍是至少一次）。
     */
    public void acknowledge(Claim claim) {
        Objects.requireNonNull(claim, "claim");
        try {
            Long removed = redis.execute(ACK_SCRIPT, List.of(key),
                    claim.member(), Long.toString(claim.leaseDeadline()));
            if (removed != null && removed > 0) {
                acknowledged.incrementAndGet();
                markRedisAvailable();
            } else {
                leaseLost.incrementAndGet();
                log.warn("延迟任务 ACK 被拒绝：租约已过期并被其他消费者重新领取，本次 ACK 不会删除任务。"
                                + " key={}, member={}, leaseDeadline={}；如果频繁出现请调大 delay.queue.lease 或减小 batch-size",
                        key, claim.member(), claim.leaseDeadline());
            }
        } catch (RuntimeException e) {
            onRedisFailure("ack", e);
        }
    }

    /**
     * 处理器失败后把任务改回原到期时间，让它在下一轮被重新领取。
     * 校验失败（score 已不是本次租约的截止时间）时只记 WARN 和指标。
     */
    public void requeue(Claim claim) {
        Objects.requireNonNull(claim, "claim");
        try {
            Long moved = redis.execute(REQUEUE_SCRIPT, List.of(key),
                    claim.member(), Long.toString(claim.leaseDeadline()), Long.toString(claim.dueAt()));
            if (moved != null && moved > 0) {
                requeued.incrementAndGet();
                markRedisAvailable();
            } else {
                leaseLost.incrementAndGet();
                log.warn("延迟任务重新入队被拒绝：租约已过期并被重新领取。 key={}, member={}, leaseDeadline={}",
                        key, claim.member(), claim.leaseDeadline());
            }
        } catch (RuntimeException e) {
            onRedisFailure("requeue", e);
        }
    }

    /**
     * 供消费线程记录"处理器抛异常"的指标。
     */
    void recordHandlerFailure() {
        failed.incrementAndGet();
    }

    private static List<Claim> parseClaims(List<?> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        if (raw.size() % 2 == 0) {
            throw new IllegalStateException("领取结果格式不合法，元素个数应为奇数: " + raw.size());
        }
        long leaseDeadline = Long.parseLong(String.valueOf(raw.get(0)));
        List<Claim> claims = new ArrayList<>((raw.size() - 1) / 2);
        for (int i = 1; i + 1 < raw.size(); i += 2) {
            claims.add(new Claim(String.valueOf(raw.get(i)), Long.parseLong(String.valueOf(raw.get(i + 1))),
                    leaseDeadline));
        }
        return claims;
    }

    private static void requireMember(String member) {
        if (member == null || member.isBlank()) {
            throw new IllegalArgumentException("member 不能为空");
        }
    }

    private void markRedisAvailable() {
        if (degraded.compareAndSet(true, false)) {
            log.info("延迟队列 Redis 访问已恢复: key={}", key);
        }
    }

    private void onRedisFailure(String operation, RuntimeException e) {
        if (degraded.compareAndSet(false, true)) {
            log.warn("延迟队列 Redis {} 操作失败，将在下一轮轮询自动重试（后续同类故障只在 DEBUG 输出）: key={}",
                    operation, key, e);
        } else {
            log.debug("延迟队列 Redis {} 操作失败: key={}", operation, key, e);
        }
    }
}
