package io.github.bitingly.delayqueue;

import io.github.bitingly.delayqueue.internal.DelayQueueConsumer;
import io.github.bitingly.delayqueue.internal.RedisDelayQueue;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * 自动配置的装配行为：有 Redis + 有 Handler 才启动消费线程；只有生产者时不起线程。
 */
class DelayQueueAutoConfigurationTest {

    @Test
    void createsQueueAndConsumerWhenHandlerBeanIsPresent() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.registerBean(StringRedisTemplate.class, () -> mock(StringRedisTemplate.class));
            context.registerBean(DelayTaskHandler.class, () -> member -> {
            });
            context.register(DelayQueueAutoConfiguration.class);
            context.refresh();

            assertThat(context.getBean(DelayQueue.class)).isInstanceOf(RedisDelayQueue.class);
            assertThat(context.getBean(DelayQueueConsumer.class)).isNotNull();
        }
    }

    @Test
    void doesNotStartConsumerWithoutHandlerBean() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.registerBean(StringRedisTemplate.class, () -> mock(StringRedisTemplate.class));
            context.register(DelayQueueAutoConfiguration.class);
            context.refresh();

            assertThat(context.getBean(DelayQueue.class)).isInstanceOf(RedisDelayQueue.class);
            assertThat(context.getBeansOfType(DelayQueueConsumer.class)).isEmpty();
        }
    }
}
