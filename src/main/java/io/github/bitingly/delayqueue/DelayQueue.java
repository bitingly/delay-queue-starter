package io.github.bitingly.delayqueue;

import java.time.Duration;
import java.time.Instant;

/**
 * 基于 Redis ZSet 的延迟任务队列（至少一次投递）。
 *
 * <p>典型用法：
 * <pre>{@code
 * delayQueue.submit("order-123", Duration.ofMinutes(30));
 * }</pre>
 *
 * <p><b>至少一次</b>：同一个 member 可能被投递多次（进程崩溃后租约到期被重新领取、
 * 处理耗时超过租约被其他实例重新领取、处理器抛异常后重试），
 * 因此 {@link DelayTaskHandler#handle(String)} 必须幂等。
 *
 * <p><b>Redis 异常</b>：本接口的方法同步访问 Redis，Redis 不可用或命令执行失败时抛出
 * {@link DelayQueueException}，由调用方决定降级策略（记录日志、事务回滚、走自己的兜底链路）。
 * 后台消费线程不会把异常抛给调用方，具体行为见 README。
 */
public interface DelayQueue {

    /**
     * 延迟 {@code delay} 之后触发任务。
     *
     * <p>重复提交同一个 member 会覆盖原来的到期时间。
     *
     * @param member 任务标识，也是 {@link DelayTaskHandler#handle(String)} 的入参，不能为空白
     * @param delay  延迟时长；非正数表示立即到期
     * @throws DelayQueueException Redis 写入失败
     */
    void submit(String member, Duration delay);

    /**
     * 在指定的绝对时刻触发任务。
     *
     * @param member 任务标识，不能为空白
     * @param dueAt  到期时刻；已经过去的时间表示立即到期
     * @throws DelayQueueException Redis 写入失败
     */
    void submitAt(String member, Instant dueAt);

    /**
     * 取消任务（从 ZSet 中删除该 member）。
     *
     * <p>如果任务已经被某个消费者领取并正在处理，取消无法阻止本次执行：
     * 处理器必须自己判断"是否还需要处理"（例如订单已支付就直接返回）。
     *
     * @return {@code true} 表示确实删除了成员；{@code false} 表示任务不存在或已被领取
     * @throws DelayQueueException Redis 访问失败
     */
    boolean cancel(String member);

    /**
     * 队列中的成员数量。
     *
     * <p>包含正在处理中（已领取但还没 ACK）的任务，因此不等于"待处理任务数"。
     * 需要精确统计时请结合业务状态判断。
     *
     * @throws DelayQueueException Redis 访问失败
     */
    long size();

    /**
     * 任务是否仍在队列中（尚未 ACK）。
     *
     * @throws DelayQueueException Redis 访问失败
     */
    boolean contains(String member);

    /**
     * 当前实例启动以来的累计指标，方便接入日志或 Micrometer。
     */
    Metrics metrics();

    /**
     * 计数器快照。所有值都是本 JVM 实例内的累计值，重启后归零，不做持久化。
     *
     * @param submitted    成功写入的任务数
     * @param claimed      领取到的任务数（含重试）
     * @param acknowledged 成功 ACK 的任务数
     * @param requeued     处理器抛异常后成功改回原到期时间的任务数
     * @param failed       处理器抛异常的次数
     * @param leaseLost    ACK 或改回原到期时间被拒绝的次数（租约已失效、任务已被其他消费者重新领取）
     */
    record Metrics(long submitted, long claimed, long acknowledged, long requeued, long failed, long leaseLost) {
    }
}
