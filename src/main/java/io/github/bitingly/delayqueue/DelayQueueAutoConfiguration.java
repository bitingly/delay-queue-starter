package io.github.bitingly.delayqueue;

import io.github.bitingly.delayqueue.internal.DelayQueueConsumer;
import io.github.bitingly.delayqueue.internal.RedisDelayQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * 延迟队列自动配置。
 *
 * <p>生效条件：类路径上有 {@link StringRedisTemplate}，且应用里有对应的 Bean
 * （只要引入 spring-boot-starter-data-redis 并配置了 Redis 连接，Spring Boot 就会提供）。
 * 没有 Redis 的环境不会因为引入本 starter 而启动失败。
 *
 * <p>消费线程只在应用里存在 {@link DelayTaskHandler} Bean 时才会创建：
 * 如果某个实例只负责提交任务（例如 Web 应用），不要注册 Handler，它就不会轮询 Redis。
 */
@AutoConfiguration(after = RedisAutoConfiguration.class)
@ConditionalOnClass(StringRedisTemplate.class)
@ConditionalOnBean(StringRedisTemplate.class)
@EnableConfigurationProperties(DelayQueueProperties.class)
public class DelayQueueAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(DelayQueueAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean(DelayQueue.class)
    public RedisDelayQueue delayQueue(StringRedisTemplate redis, DelayQueueProperties properties) {
        return new RedisDelayQueue(redis, properties.getKey(), properties.getLease().toMillis());
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean({DelayTaskHandler.class, RedisDelayQueue.class})
    public DelayQueueConsumer delayQueueConsumer(RedisDelayQueue delayQueue, DelayTaskHandler handler,
                                                 DelayQueueProperties properties) {
        if (properties.getLease().compareTo(properties.getPollInterval()) <= 0) {
            log.warn("delay.queue.lease ({}) 不大于 delay.queue.poll-interval ({})，"
                            + "任务可能在处理完成前就被重新领取并重复执行，请调大 lease 或调小 poll-interval",
                    properties.getLease(), properties.getPollInterval());
        }
        return new DelayQueueConsumer(delayQueue, handler, properties);
    }
}
