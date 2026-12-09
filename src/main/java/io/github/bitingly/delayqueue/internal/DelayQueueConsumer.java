package io.github.bitingly.delayqueue.internal;

import io.github.bitingly.delayqueue.DelayQueueProperties;
import io.github.bitingly.delayqueue.DelayTaskHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 自带单线程轮询的消费者：claimDue → 逐个 handle → acknowledge。
 *
 * <p>没有用 {@code @Scheduled}，原因是：
 * <ul>
 *   <li>库不应该要求使用者加 {@code @EnableScheduling}，也不应该改全局调度配置；</li>
 *   <li>用 {@link SmartLifecycle} 可以随 Spring 上下文精确启停，关闭时优雅收尾；</li>
 *   <li>单线程保证同一个实例不会并发处理同一批任务（多实例之间的并发由租约保证）。</li>
 * </ul>
 *
 * <p>轮询任务吞掉所有 {@link Throwable}：{@link ScheduledExecutorService#scheduleWithFixedDelay}
 * 在任务抛出异常后会永久停止调度，这里必须兜住，否则一次意外的 {@link Error} 就会让消费线程静默死掉。
 */
public class DelayQueueConsumer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(DelayQueueConsumer.class);

    /**
     * 尽量晚启动、尽量早停止：等其它 Bean（尤其是数据库、Redis 连接池）就绪后再开始轮询，
     * 关闭时先停下轮询，避免在其它 Bean 销毁后继续访问它们。
     */
    private static final int PHASE = Integer.MAX_VALUE - 1000;

    private static final long SHUTDOWN_TIMEOUT_SECONDS = 5L;

    private final RedisDelayQueue queue;
    private final DelayTaskHandler handler;
    private final DelayQueueProperties properties;

    private final Object lifecycleMonitor = new Object();

    private volatile ScheduledExecutorService executor;

    private volatile boolean running;

    public DelayQueueConsumer(RedisDelayQueue queue, DelayTaskHandler handler, DelayQueueProperties properties) {
        this.queue = Objects.requireNonNull(queue, "queue");
        this.handler = Objects.requireNonNull(handler, "handler");
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    @Override
    public void start() {
        synchronized (lifecycleMonitor) {
            if (running) {
                return;
            }
            long intervalMillis = Math.max(1L, properties.getPollInterval().toMillis());
            ScheduledExecutorService scheduled = Executors.newSingleThreadScheduledExecutor(
                    runnable -> {
                        Thread thread = new Thread(runnable, "delay-queue-" + properties.getKey());
                        thread.setDaemon(true);
                        return thread;
                    });
            scheduled.scheduleWithFixedDelay(this::pollSafely, 0L, intervalMillis, TimeUnit.MILLISECONDS);
            this.executor = scheduled;
            this.running = true;
            log.info("延迟队列消费者已启动: key={}, pollInterval={}, batchSize={}, lease={}",
                    properties.getKey(), properties.getPollInterval(), properties.getBatchSize(),
                    properties.getLease());
        }
    }

    @Override
    public void stop() {
        ScheduledExecutorService scheduled;
        synchronized (lifecycleMonitor) {
            scheduled = this.executor;
            this.executor = null;
            this.running = false;
        }
        if (scheduled == null) {
            return;
        }
        scheduled.shutdown();
        try {
            if (!scheduled.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                scheduled.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduled.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("延迟队列消费者已停止: key={}", properties.getKey());
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    /**
     * 执行一轮轮询，并且保证不把异常抛给调度器。
     */
    void pollSafely() {
        try {
            pollOnce();
        } catch (Throwable t) {
            log.error("延迟队列轮询异常，本轮跳过，下一轮继续: key={}", properties.getKey(), t);
        }
    }

    /**
     * 执行一轮轮询：领取一批到期任务，逐个处理并 ACK；处理器失败时不 ACK，改回原到期时间。
     */
    void pollOnce() {
        List<RedisDelayQueue.Claim> claims = queue.claimDue(properties.getBatchSize());
        if (claims.isEmpty()) {
            return;
        }
        if (log.isDebugEnabled()) {
            log.debug("延迟队列领取到 {} 个到期任务: key={}", claims.size(), properties.getKey());
        }
        for (RedisDelayQueue.Claim claim : claims) {
            handleOne(claim);
        }
    }

    private void handleOne(RedisDelayQueue.Claim claim) {
        try {
            handler.handle(claim.member());
        } catch (Exception e) {
            queue.recordHandlerFailure();
            log.warn("延迟任务处理失败，不 ACK，改回原到期时间等待下一轮重试: key={}, member={}, dueAt={}",
                    properties.getKey(), claim.member(), claim.dueAt(), e);
            queue.requeue(claim);
            return;
        }
        queue.acknowledge(claim);
    }
}
