package io.github.bitingly.delayqueue.internal;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.bitingly.delayqueue.DelayQueueException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 不依赖真实 Redis：用 Mockito 模拟 {@link StringRedisTemplate} 和 Lua 调用。
 */
@ExtendWith(MockitoExtension.class)
class RedisDelayQueueTest {

    private static final String KEY = "test:delay:queue";
    private static final long LEASE_MILLIS = 60_000L;
    private static final long LEASE_DEADLINE = 1_700_000_060_000L;

    @Mock
    private StringRedisTemplate redis;

    @Mock
    private ZSetOperations<String, String> zset;

    private RedisDelayQueue queue;

    @BeforeEach
    void setUp() {
        queue = new RedisDelayQueue(redis, KEY, LEASE_MILLIS);
    }

    @Test
    void submitWritesAbsoluteDueTimeAsScore() {
        when(redis.opsForZSet()).thenReturn(zset);
        when(zset.add(eq(KEY), eq("order-1"), anyDouble())).thenReturn(true);

        long before = System.currentTimeMillis();
        queue.submit("order-1", Duration.ofMinutes(30));
        long after = System.currentTimeMillis();

        ArgumentCaptor<Double> score = ArgumentCaptor.forClass(Double.class);
        verify(zset).add(eq(KEY), eq("order-1"), score.capture());
        assertThat(score.getValue()).isBetween(
                (double) (before + Duration.ofMinutes(30).toMillis()),
                (double) (after + Duration.ofMinutes(30).toMillis()));
        assertThat(queue.metrics().submitted()).isEqualTo(1);
    }

    @Test
    void submitAtWritesAbsoluteEpochMillis() {
        when(redis.opsForZSet()).thenReturn(zset);
        long dueAt = 1_700_000_000_000L;

        queue.submitAt("order-2", Instant.ofEpochMilli(dueAt));

        verify(zset).add(KEY, "order-2", (double) dueAt);
    }

    @Test
    void claimDueParsesMembersAndBuildsLeaseDeadlineClaim() {
        when(redis.execute(RedisDelayQueue.CLAIM_SCRIPT, List.of(KEY), "60000", "100"))
                .thenReturn(List.of("1700000060000", "order-1", "1699999990000",
                        "order-2", "1699999980000"));

        List<RedisDelayQueue.Claim> claims = queue.claimDue(100);

        assertThat(claims).containsExactly(
                new RedisDelayQueue.Claim("order-1", 1_699_999_990_000L, LEASE_DEADLINE),
                new RedisDelayQueue.Claim("order-2", 1_699_999_980_000L, LEASE_DEADLINE));
        verify(redis).execute(RedisDelayQueue.CLAIM_SCRIPT, List.of(KEY), "60000", "100");
        assertThat(queue.metrics().claimed()).isEqualTo(2);
    }

    @Test
    void acknowledgeUsesLeaseDeadlineAndWarnsWhenLeaseIsLost() {
        when(redis.execute(RedisDelayQueue.ACK_SCRIPT, List.of(KEY), "order-1", "1700000060000"))
                .thenReturn(0L);

        ListAppender<ILoggingEvent> appender = attachAppender();
        try {
            queue.acknowledge(new RedisDelayQueue.Claim("order-1", 1_699_999_990_000L, LEASE_DEADLINE));
        } finally {
            detachAppender(appender);
        }

        verify(redis).execute(RedisDelayQueue.ACK_SCRIPT, List.of(KEY), "order-1", "1700000060000");
        assertThat(appender.list).anySatisfy(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getFormattedMessage()).contains("ACK 被拒绝").contains("order-1");
        });
        assertThat(queue.metrics().leaseLost()).isEqualTo(1);
        assertThat(queue.metrics().acknowledged()).isZero();
    }

    @Test
    void acknowledgeRemovesMemberWhenLeaseIsStillOurs() {
        when(redis.execute(RedisDelayQueue.ACK_SCRIPT, List.of(KEY), "order-1", "1700000060000"))
                .thenReturn(1L);

        queue.acknowledge(new RedisDelayQueue.Claim("order-1", 1_699_999_990_000L, LEASE_DEADLINE));

        assertThat(queue.metrics().acknowledged()).isEqualTo(1);
        assertThat(queue.metrics().leaseLost()).isZero();
    }

    @Test
    void cancelRemovesMemberFromQueue() {
        when(redis.opsForZSet()).thenReturn(zset);
        when(zset.remove(KEY, "order-1")).thenReturn(1L);

        assertThat(queue.cancel("order-1")).isTrue();

        verify(zset).remove(KEY, "order-1");
    }

    @Test
    void claimDueReturnsEmptyWhenRedisFails() {
        when(redis.execute(RedisDelayQueue.CLAIM_SCRIPT, List.of(KEY), "60000", "100"))
                .thenThrow(new IllegalStateException("redis down"));

        assertThat(queue.claimDue(100)).isEmpty();
        assertThat(queue.metrics().claimed()).isZero();
    }

    @Test
    void submitWrapsRedisFailureInDelayQueueException() {
        when(redis.opsForZSet()).thenReturn(zset);
        when(zset.add(anyString(), anyString(), anyDouble()))
                .thenThrow(new IllegalStateException("redis down"));

        assertThatThrownBy(() -> queue.submit("order-1", Duration.ofSeconds(5)))
                .isInstanceOf(DelayQueueException.class)
                .hasMessageContaining("order-1")
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void sizeAndContainsQueryTheZSet() {
        when(redis.opsForZSet()).thenReturn(zset);
        when(zset.zCard(KEY)).thenReturn(3L);
        when(zset.score(KEY, "order-1")).thenReturn(1_700_000_000_000.0);
        when(zset.score(KEY, "order-2")).thenReturn(null);

        assertThat(queue.size()).isEqualTo(3L);
        assertThat(queue.contains("order-1")).isTrue();
        assertThat(queue.contains("order-2")).isFalse();
    }

    private static ListAppender<ILoggingEvent> attachAppender() {
        Logger logger = (Logger) LoggerFactory.getLogger(RedisDelayQueue.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        return appender;
    }

    private static void detachAppender(ListAppender<ILoggingEvent> appender) {
        Logger logger = (Logger) LoggerFactory.getLogger(RedisDelayQueue.class);
        logger.detachAppender(appender);
    }
}
