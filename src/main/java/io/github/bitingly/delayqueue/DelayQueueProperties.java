package io.github.bitingly.delayqueue;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * 延迟队列配置，前缀 {@code delay.queue}。
 *
 * <pre>{@code
 * delay:
 *   queue:
 *     key: my:delay:queue
 *     poll-interval: 1s
 *     batch-size: 100
 *     lease: 60s
 * }</pre>
 */
@ConfigurationProperties(prefix = DelayQueueProperties.PREFIX)
public class DelayQueueProperties {

    public static final String PREFIX = "delay.queue";

    /** 队列使用的 Redis ZSet key，不同业务使用不同 key。 */
    private String key = "delay:queue";

    /** 轮询间隔，同时决定延迟精度；不建议小于 100ms。 */
    private Duration pollInterval = Duration.ofSeconds(1);

    /** 每轮最多领取的任务数。 */
    private int batchSize = 100;

    /** 租约时长，必须大于单批任务的最坏处理耗时，否则任务会被重复领取。 */
    private Duration lease = Duration.ofSeconds(60);

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("delay.queue.key 不能为空");
        }
        this.key = key;
    }

    public Duration getPollInterval() {
        return pollInterval;
    }

    public void setPollInterval(Duration pollInterval) {
        if (pollInterval == null || pollInterval.isZero() || pollInterval.isNegative()) {
            throw new IllegalArgumentException("delay.queue.poll-interval 必须大于 0");
        }
        if (pollInterval.toMillis() < 1) {
            throw new IllegalArgumentException("delay.queue.poll-interval 不能小于 1ms");
        }
        this.pollInterval = pollInterval;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalArgumentException("delay.queue.batch-size 必须大于 0");
        }
        this.batchSize = batchSize;
    }

    public Duration getLease() {
        return lease;
    }

    public void setLease(Duration lease) {
        if (lease == null || lease.isZero() || lease.isNegative()) {
            throw new IllegalArgumentException("delay.queue.lease 必须大于 0");
        }
        this.lease = lease;
    }

    @Override
    public String toString() {
        return "DelayQueueProperties{key='" + key + "', pollInterval=" + pollInterval
                + ", batchSize=" + batchSize + ", lease=" + lease + "}";
    }
}
