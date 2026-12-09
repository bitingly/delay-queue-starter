package io.github.bitingly.delayqueue;

/**
 * 延迟任务处理器。使用者只需把它实现成一个 Spring Bean，自动配置就会启动消费线程。
 *
 * <p><b>必须幂等</b>：本库只保证"至少一次"投递（at-least-once），同一个 member 可能被处理多次：
 * <ul>
 *   <li>进程崩溃：租约到期后任务被重新领取；</li>
 *   <li>处理耗时超过 {@code delay.queue.lease}：其他实例会重新领取；</li>
 *   <li>{@link #handle(String)} 抛出异常：任务不 ACK，被改回原到期时间，下一轮重试。</li>
 * </ul>
 *
 * <p><b>执行时间</b>：处理耗时应当明显小于 {@code delay.queue.lease}（默认 60s）。
 * 如果确实需要执行长任务，请在本方法内把任务交给业务线程池后快速返回，不要阻塞轮询线程。
 *
 * <p><b>失败处理</b>：抛出 {@link RuntimeException} 后任务会一直重试，本库不做重试次数限制。
 * 请在实现内部处理"永远失败"的任务（记录、告警、转人工），否则它会按轮询间隔持续重试。
 */
@FunctionalInterface
public interface DelayTaskHandler {

    /**
     * 处理一个到期的任务。
     *
     * @param member 提交时使用的任务标识
     * @throws RuntimeException 抛出后任务不会 ACK，而是改回原到期时间等待下一轮重试
     */
    void handle(String member);
}
