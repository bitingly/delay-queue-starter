package io.github.bitingly.delayqueue;

/**
 * 延迟队列访问 Redis 失败时抛出的运行时异常。
 *
 * <p>{@link DelayQueue} 的读写方法在这种情况下抛出本异常，调用方可以捕获后降级，
 * 或者直接让业务失败；原始异常保留在 {@link #getCause()} 中。
 */
public class DelayQueueException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public DelayQueueException(String message) {
        super(message);
    }

    public DelayQueueException(String message, Throwable cause) {
        super(message, cause);
    }
}
