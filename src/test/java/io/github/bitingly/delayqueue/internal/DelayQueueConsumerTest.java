package io.github.bitingly.delayqueue.internal;

import io.github.bitingly.delayqueue.DelayQueueProperties;
import io.github.bitingly.delayqueue.DelayTaskHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 消费循环：processor 抛异常时不 ACK、改回原到期时间；空批次不触发 handler。
 */
@ExtendWith(MockitoExtension.class)
class DelayQueueConsumerTest {

    private static final String KEY = "test:delay:queue";
    private static final long LEASE_DEADLINE = 1_700_000_060_000L;
    private static final long DUE_AT = 1_699_999_990_000L;

    @Mock
    private StringRedisTemplate redis;

    @Mock
    private DelayTaskHandler handler;

    private RedisDelayQueue queue;

    private DelayQueueConsumer consumer;

    @BeforeEach
    void setUp() {
        DelayQueueProperties properties = new DelayQueueProperties();
        properties.setKey(KEY);
        properties.setBatchSize(10);
        queue = new RedisDelayQueue(redis, KEY, properties.getLease().toMillis());
        consumer = new DelayQueueConsumer(queue, handler, properties);
    }

    @Test
    void handlerFailureRequeuesToOriginalDueTimeInsteadOfAck() {
        when(redis.execute(RedisDelayQueue.CLAIM_SCRIPT, List.of(KEY), "60000", "10"))
                .thenReturn(List.of("1700000060000", "order-1", "1699999990000"));
        when(redis.execute(RedisDelayQueue.REQUEUE_SCRIPT, List.of(KEY), "order-1", "1700000060000",
                "1699999990000")).thenReturn(1L);
        doThrow(new IllegalStateException("boom")).when(handler).handle("order-1");

        consumer.pollOnce();

        verify(handler).handle("order-1");
        verify(redis, never()).execute(RedisDelayQueue.ACK_SCRIPT, List.of(KEY), "order-1", "1700000060000");
        verify(redis).execute(RedisDelayQueue.REQUEUE_SCRIPT, List.of(KEY), "order-1", "1700000060000",
                "1699999990000");
        assertThat(queue.metrics().failed()).isEqualTo(1);
        assertThat(queue.metrics().requeued()).isEqualTo(1);
        assertThat(queue.metrics().acknowledged()).isZero();
        assertThat(queue.metrics().leaseLost()).isZero();
    }

    @Test
    void emptyBatchDoesNotInvokeHandler() {
        when(redis.execute(RedisDelayQueue.CLAIM_SCRIPT, List.of(KEY), "60000", "10"))
                .thenReturn(List.of());

        consumer.pollOnce();

        verifyNoInteractions(handler);
        verify(redis, never()).execute(RedisDelayQueue.ACK_SCRIPT, List.of(KEY), "order-1", "1700000060000");
        verify(redis, never()).execute(RedisDelayQueue.REQUEUE_SCRIPT, List.of(KEY), "order-1",
                "1700000060000", "1699999990000");
        assertThat(queue.metrics().claimed()).isZero();
    }

    @Test
    void successfulHandlerIsAcknowledged() {
        when(redis.execute(RedisDelayQueue.CLAIM_SCRIPT, List.of(KEY), "60000", "10"))
                .thenReturn(List.of("1700000060000", "order-1", "1699999990000"));
        when(redis.execute(RedisDelayQueue.ACK_SCRIPT, List.of(KEY), "order-1", "1700000060000"))
                .thenReturn(1L);

        consumer.pollOnce();

        verify(handler).handle("order-1");
        verify(redis).execute(RedisDelayQueue.ACK_SCRIPT, List.of(KEY), "order-1", "1700000060000");
        assertThat(queue.metrics().acknowledged()).isEqualTo(1);
        assertThat(queue.metrics().requeued()).isZero();
    }

    @Test
    void pollSafelySwallowsThrowableSoSchedulingNeverStops() {
        when(redis.execute(RedisDelayQueue.CLAIM_SCRIPT, List.of(KEY), "60000", "10"))
                .thenThrow(new AssertionError("boom"));

        consumer.pollSafely();

        verifyNoInteractions(handler);
    }
}
