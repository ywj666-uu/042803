package com.scheduler.concurrency;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * 信号量限流器
 * 
 * <p>改进设计：</p>
 * <ul>
 *   <li>函数式包容性设计：支持所有异常类型的安全处理</li>
 *   <li>防御性资源回收：try-with-resources + AutoCloseable 从根本上杜绝泄漏</li>
 *   <li>熔断降级：队列过长时直接拒绝，防止无限等待</li>
 *   <li>正确的中断处理：保持中断状态传播</li>
 * </ul>
 */
public class SemaphoreLimiter {
    private static final Logger logger = LoggerFactory.getLogger(SemaphoreLimiter.class);

    public static final int DEFAULT_CONCURRENCY = 10;
    public static final long DEFAULT_ACQUIRE_TIMEOUT = 5000;
    public static final int DEFAULT_MAX_QUEUE_LENGTH = 100;

    private final Semaphore semaphore;
    private final int maxConcurrency;
    private final long acquireTimeout;
    private final int maxQueueLength;
    private final boolean fair;

    private final AtomicLong acquiredCount = new AtomicLong(0);
    private final AtomicLong releasedCount = new AtomicLong(0);
    private final AtomicLong rejectedCount = new AtomicLong(0);
    private final AtomicLong timeoutCount = new AtomicLong(0);
    private final AtomicLong interruptedCount = new AtomicLong(0);

    private final AtomicBoolean started = new AtomicBoolean(true);
    private final CircuitBreaker circuitBreaker;

    /**
     * 熔断器配置
     */
    public static class CircuitBreaker {
        private final int maxQueueLength;
        private final double highLoadThreshold;

        public CircuitBreaker(int maxQueueLength) {
            this(maxQueueLength, 0.8);
        }

        public CircuitBreaker(int maxQueueLength, double highLoadThreshold) {
            this.maxQueueLength = maxQueueLength;
            this.highLoadThreshold = highLoadThreshold;
        }

        public boolean shouldReject(int queueLength, int maxConcurrency, int usedPermits) {
            if (queueLength >= maxQueueLength) {
                return true;
            }
            double loadFactor = (double) usedPermits / maxConcurrency;
            return loadFactor >= highLoadThreshold && queueLength > maxQueueLength * 0.5;
        }
    }

    /**
     * 默认构造函数
     */
    public SemaphoreLimiter() {
        this(DEFAULT_CONCURRENCY);
    }

    /**
     * 构造函数
     *
     * @param maxConcurrency 最大并发数
     */
    public SemaphoreLimiter(int maxConcurrency) {
        this(maxConcurrency, DEFAULT_ACQUIRE_TIMEOUT, false);
    }

    /**
     * 构造函数
     *
     * @param maxConcurrency  最大并发数
     * @param acquireTimeout  获取超时时间（毫秒）
     * @param fair            是否公平
     */
    public SemaphoreLimiter(int maxConcurrency, long acquireTimeout, boolean fair) {
        this(maxConcurrency, acquireTimeout, fair, DEFAULT_MAX_QUEUE_LENGTH);
    }

    /**
     * 构造函数
     *
     * @param maxConcurrency   最大并发数
     * @param acquireTimeout   获取超时时间（毫秒）
     * @param fair             是否公平
     * @param maxQueueLength   最大等待队列长度
     */
    public SemaphoreLimiter(int maxConcurrency, long acquireTimeout, boolean fair, int maxQueueLength) {
        if (maxConcurrency <= 0) {
            throw new IllegalArgumentException("Max concurrency must be positive: " + maxConcurrency);
        }
        if (acquireTimeout <= 0) {
            throw new IllegalArgumentException("Acquire timeout must be positive: " + acquireTimeout);
        }
        if (maxQueueLength <= 0) {
            throw new IllegalArgumentException("Max queue length must be positive: " + maxQueueLength);
        }

        this.maxConcurrency = maxConcurrency;
        this.acquireTimeout = acquireTimeout;
        this.fair = fair;
        this.maxQueueLength = maxQueueLength;
        this.semaphore = new Semaphore(maxConcurrency, fair);
        this.circuitBreaker = new CircuitBreaker(maxQueueLength);
    }

    /**
     * 使用 try-with-resources 的许可证持有者
     * 从根本上保证资源被释放
     */
    public class Permit implements AutoCloseable {
        private final int permits;
        private volatile boolean released = false;

        private Permit(int permits) {
            this.permits = permits;
        }

        /**
         * 检查许可证是否有效
         */
        public boolean isValid() {
            return !released;
        }

        /**
         * 释放许可证
         * 被 try-with-resources 自动调用
         */
        @Override
        public void close() {
            if (!released) {
                synchronized (this) {
                    if (!released) {
                        releaseInternal(permits);
                        released = true;
                    }
                }
            }
        }
    }

    /**
     * 获取许可证（使用 try-with-resources 模式）
     * 
     * <p>示例用法：</p>
     * <pre>
     * try (Permit permit = limiter.acquirePermit()) {
     *     // 执行任务
     * } // 自动释放，无论成功还是异常
     * </pre>
     *
     * @return 许可证持有者（AutoCloseable）
     * @throws InterruptedException         如果线程被中断
     * @throws RejectedExecutionException   如果被熔断拒绝
     */
    public Permit acquirePermit() throws InterruptedException, RejectedExecutionException {
        return acquirePermit(1, acquireTimeout, TimeUnit.MILLISECONDS);
    }

    /**
     * 获取许可证（带超时）
     *
     * @param permits  许可证数量
     * @param timeout  超时时间
     * @param unit     时间单位
     * @return 许可证持有者
     * @throws InterruptedException         如果线程被中断
     * @throws RejectedExecutionException   如果被熔断拒绝
     */
    public Permit acquirePermit(int permits, long timeout, TimeUnit unit) 
            throws InterruptedException, RejectedExecutionException {
        if (!started.get()) {
            throw new IllegalStateException("Limiter is not started");
        }
        if (permits <= 0) {
            throw new IllegalArgumentException("Permits must be positive: " + permits);
        }
        if (permits > maxConcurrency) {
            throw new IllegalArgumentException(
                "Permits (" + permits + ") exceeds max concurrency (" + maxConcurrency + ")");
        }

        // 熔断降级：检查队列长度
        int queueLength = semaphore.getQueueLength();
        int usedPermits = maxConcurrency - semaphore.availablePermits();

        if (circuitBreaker.shouldReject(queueLength, maxConcurrency, usedPermits)) {
            rejectedCount.incrementAndGet();
            String reason = String.format(
                "Circuit breaker open - queue: %d/%d, used: %d/%d",
                queueLength, maxQueueLength, usedPermits, maxConcurrency);
            logger.warn("Rejecting request: {}", reason);
            throw new RejectedExecutionException(reason);
        }

        boolean acquired = false;
        try {
            acquiredCount.addAndGet(permits);
            acquired = semaphore.tryAcquire(permits, timeout, unit);
            
            if (!acquired) {
                timeoutCount.incrementAndGet();
                acquiredCount.addAndGet(-permits);
                throw new TimeoutException(String.format(
                    "Failed to acquire permit after %d %s. Available: %d, Used: %d, Queue: %d",
                    timeout, unit, semaphore.availablePermits(), usedPermits, queueLength));
            }

            if (logger.isDebugEnabled()) {
                logger.debug("Acquired {} permit(s). Available: {}, Used: {}, Queue: {}",
                    permits, semaphore.availablePermits(), usedPermits, queueLength);
            }

            return new Permit(permits);

        } catch (InterruptedException e) {
            if (!acquired) {
                acquiredCount.addAndGet(-permits);
            }
            interruptedCount.incrementAndGet();
            logger.debug("Thread interrupted while acquiring permit", e);
            // 保持中断状态，让调用者处理
            Thread.currentThread().interrupt();
            throw e;
        }
    }

    /**
     * 执行任务（函数式编程 + 防御性资源回收）
     * 
     * <p>设计保证：</p>
     * <ul>
     *   <li>无论任务成功、抛出受检异常还是运行时异常，都保证 release()</li>
     *   <li>使用 try-with-resources 从根本上杜绝泄漏</li>
     *   <li>正确处理 InterruptedException，保持中断状态传播</li>
     * </ul>
     *
     * @param task  任务（支持返回值和受检异常）
     * @param <T>   返回类型
     * @param <E>   异常类型
     * @return 任务结果
     * @throws E                    任务抛出的异常
     * @throws InterruptedException  如果线程被中断
     */
    public <T, E extends Exception> T executeWithPermit(CheckedSupplier<T, E> task) 
            throws E, InterruptedException {
        Objects.requireNonNull(task, "Task cannot be null");

        // 使用 try-with-resources 确保许可证被释放
        try (Permit permit = acquirePermit()) {
            return task.get();
        }
        // Permit.close() 会被自动调用，无论：
        // 1. 任务正常返回
        // 2. 任务抛出受检异常 E
        // 3. 任务抛出运行时异常 RuntimeException
        // 4. 任务抛出错误 Error
    }

    /**
     * 执行任务（带超时的函数式版本）
     */
    public <T, E extends Exception> T executeWithPermit(
            int permits, long timeout, TimeUnit unit, CheckedSupplier<T, E> task) 
            throws E, InterruptedException {
        Objects.requireNonNull(task, "Task cannot be null");

        try (Permit permit = acquirePermit(permits, timeout, unit)) {
            return task.get();
        }
    }

    /**
     * 执行任务（Runnable版本）
     */
    public void executeWithPermit(CheckedRunnable task) throws InterruptedException {
        Objects.requireNonNull(task, "Task cannot be null");

        try (Permit permit = acquirePermit()) {
            task.run();
        }
    }

    /**
     * 内部释放方法
     */
    private void releaseInternal(int permits) {
        semaphore.release(permits);
        releasedCount.addAndGet(permits);

        if (logger.isDebugEnabled()) {
            logger.debug("Released {} permit(s). Available: {}, Used: {}",
                permits, semaphore.availablePermits(),
                maxConcurrency - semaphore.availablePermits());
        }
    }

    /**
     * 手动释放（不推荐，优先使用 try-with-resources）
     */
    @Deprecated
    public void release() {
        releaseInternal(1);
    }

    /**
     * 手动释放（不推荐）
     */
    @Deprecated
    public void release(int permits) {
        if (permits <= 0) {
            throw new IllegalArgumentException("Permits must be positive: " + permits);
        }
        releaseInternal(permits);
    }

    /**
     * 尝试获取（非阻塞）
     */
    public boolean tryAcquire() {
        return tryAcquire(1);
    }

    /**
     * 尝试获取（非阻塞）
     */
    public boolean tryAcquire(int permits) {
        if (!started.get()) {
            return false;
        }
        if (permits <= 0) {
            throw new IllegalArgumentException("Permits must be positive: " + permits);
        }

        // 熔断检查
        if (circuitBreaker.shouldReject(
                semaphore.getQueueLength(),
                maxConcurrency,
                maxConcurrency - semaphore.availablePermits())) {
            rejectedCount.incrementAndGet();
            return false;
        }

        boolean acquired = semaphore.tryAcquire(permits);
        if (acquired) {
            acquiredCount.addAndGet(permits);
        }
        return acquired;
    }

    /**
     * 获取可用许可数
     */
    public int availablePermits() {
        return semaphore.availablePermits();
    }

    /**
     * 获取已使用的许可数
     */
    public int usedPermits() {
        return maxConcurrency - semaphore.availablePermits();
    }

    /**
     * 获取等待队列长度
     */
    public int getQueueLength() {
        return semaphore.getQueueLength();
    }

    /**
     * 停止限流器
     */
    public void stop() {
        if (started.compareAndSet(true, false)) {
            logger.info("Semaphore limiter stopped. Stats: {}", getStatistics());
        }
    }

    /**
     * 获取统计信息
     */
    public Statistics getStatistics() {
        return new Statistics(
            maxConcurrency,
            semaphore.availablePermits(),
            maxConcurrency - semaphore.availablePermits(),
            semaphore.getQueueLength(),
            acquiredCount.get(),
            releasedCount.get(),
            rejectedCount.get(),
            timeoutCount.get(),
            interruptedCount.get(),
            fair
        );
    }

    /**
     * 重置统计
     */
    public void resetStatistics() {
        acquiredCount.set(0);
        releasedCount.set(0);
        rejectedCount.set(0);
        timeoutCount.set(0);
        interruptedCount.set(0);
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    public long getAcquireTimeout() {
        return acquireTimeout;
    }

    public int getMaxQueueLength() {
        return maxQueueLength;
    }

    public boolean isFair() {
        return fair;
    }

    public boolean isStarted() {
        return started.get();
    }

    /**
     * 可抛出受检异常的 Supplier
     */
    @FunctionalInterface
    public interface CheckedSupplier<T, E extends Exception> {
        T get() throws E;
    }

    /**
     * 可抛出受检异常的 Runnable
     */
    @FunctionalInterface
    public interface CheckedRunnable {
        void run() throws InterruptedException;
    }

    /**
     * 拒绝执行异常
     */
    public static class RejectedExecutionException extends RuntimeException {
        public RejectedExecutionException(String message) {
            super(message);
        }
    }

    /**
     * 超时异常
     */
    public static class TimeoutException extends RuntimeException {
        public TimeoutException(String message) {
            super(message);
        }
    }

    /**
     * 统计信息
     */
    public static class Statistics {
        private final int maxConcurrency;
        private final int availablePermits;
        private final int usedPermits;
        private final int queueLength;
        private final long acquiredCount;
        private final long releasedCount;
        private final long rejectedCount;
        private final long timeoutCount;
        private final long interruptedCount;
        private final boolean fair;

        public Statistics(int maxConcurrency, int availablePermits, int usedPermits,
                          int queueLength, long acquiredCount, long releasedCount,
                          long rejectedCount, long timeoutCount, long interruptedCount,
                          boolean fair) {
            this.maxConcurrency = maxConcurrency;
            this.availablePermits = availablePermits;
            this.usedPermits = usedPermits;
            this.queueLength = queueLength;
            this.acquiredCount = acquiredCount;
            this.releasedCount = releasedCount;
            this.rejectedCount = rejectedCount;
            this.timeoutCount = timeoutCount;
            this.interruptedCount = interruptedCount;
            this.fair = fair;
        }

        public int getMaxConcurrency() { return maxConcurrency; }
        public int getAvailablePermits() { return availablePermits; }
        public int getUsedPermits() { return usedPermits; }
        public int getQueueLength() { return queueLength; }
        public long getAcquiredCount() { return acquiredCount; }
        public long getReleasedCount() { return releasedCount; }
        public long getRejectedCount() { return rejectedCount; }
        public long getTimeoutCount() { return timeoutCount; }
        public long getInterruptedCount() { return interruptedCount; }
        public boolean isFair() { return fair; }

        @Override
        public String toString() {
            return String.format(
                "Statistics{max=%d, available=%d, used=%d, queue=%d, " +
                "acquired=%d, released=%d, rejected=%d, timeout=%d, interrupted=%d, fair=%s}",
                maxConcurrency, availablePermits, usedPermits, queueLength,
                acquiredCount, releasedCount, rejectedCount, timeoutCount, interruptedCount, fair);
        }
    }

    /**
     * 限流器注册表
     */
    public static class LimiterRegistry {
        private final Map<String, SemaphoreLimiter> limiters = new ConcurrentHashMap<>();
        private final int defaultConcurrency;

        public LimiterRegistry() {
            this(DEFAULT_CONCURRENCY);
        }

        public LimiterRegistry(int defaultConcurrency) {
            this.defaultConcurrency = defaultConcurrency;
        }

        public SemaphoreLimiter getOrCreate(String group) {
            return limiters.computeIfAbsent(group, k -> new SemaphoreLimiter(defaultConcurrency));
        }

        public SemaphoreLimiter getOrCreate(String group, int concurrency) {
            return limiters.computeIfAbsent(group, k -> new SemaphoreLimiter(concurrency));
        }

        public SemaphoreLimiter get(String group) {
            return limiters.get(group);
        }

        public void remove(String group) {
            SemaphoreLimiter limiter = limiters.remove(group);
            if (limiter != null) {
                limiter.stop();
            }
        }

        public boolean contains(String group) {
            return limiters.containsKey(group);
        }

        public java.util.Set<String> getGroups() {
            return limiters.keySet();
        }

        public void stopAll() {
            for (SemaphoreLimiter limiter : limiters.values()) {
                limiter.stop();
            }
            limiters.clear();
        }
    }
}
