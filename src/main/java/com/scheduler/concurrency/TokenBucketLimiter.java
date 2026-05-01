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
import java.util.concurrent.locks.ReentrantLock;

/**
 * 令牌桶限流器
 * 
 * <p>改进设计：</p>
 * <ul>
 *   <li>函数式包容性设计：支持所有异常类型的安全处理</li>
 *   <li>防御性资源回收：try-with-resources + AutoCloseable</li>
 *   <li>熔断降级：队列过长时直接拒绝</li>
 *   <li>正确的中断处理：保持中断状态传播</li>
 * </ul>
 */
public class TokenBucketLimiter {
    private static final Logger logger = LoggerFactory.getLogger(TokenBucketLimiter.class);

    public static final double DEFAULT_RATE = 100.0;
    public static final long DEFAULT_CAPACITY = 1000;
    public static final long DEFAULT_ACQUIRE_TIMEOUT = 5000;
    public static final int DEFAULT_MAX_QUEUE_LENGTH = 200;

    private final double rate;
    private final long capacity;
    private final long acquireTimeout;
    private final int maxQueueLength;

    private final ReentrantLock lock = new ReentrantLock();
    private final Semaphore waitSemaphore;

    private long availableTokens;
    private long lastRefillTime;

    private final AtomicLong acquiredCount = new AtomicLong(0);
    private final AtomicLong rejectedCount = new AtomicLong(0);
    private final AtomicLong timeoutCount = new AtomicLong(0);
    private final AtomicLong interruptedCount = new AtomicLong(0);

    private final AtomicBoolean started = new AtomicBoolean(true);
    private final CircuitBreaker circuitBreaker;

    /**
     * 熔断器
     */
    public static class CircuitBreaker {
        private final int maxQueueLength;
        private final double highLoadThreshold;

        public CircuitBreaker(int maxQueueLength) {
            this(maxQueueLength, 0.85);
        }

        public CircuitBreaker(int maxQueueLength, double highLoadThreshold) {
            this.maxQueueLength = maxQueueLength;
            this.highLoadThreshold = highLoadThreshold;
        }

        public boolean shouldReject(int queueLength, long capacity, long availableTokens) {
            if (queueLength >= maxQueueLength) {
                return true;
            }
            // 如果可用令牌低于容量的15%且队列很长，则拒绝
            double tokenRatio = (double) availableTokens / capacity;
            return tokenRatio < (1.0 - highLoadThreshold) && queueLength > maxQueueLength * 0.5;
        }
    }

    /**
     * 默认构造函数
     */
    public TokenBucketLimiter() {
        this(DEFAULT_RATE, DEFAULT_CAPACITY);
    }

    /**
     * 构造函数
     *
     * @param rate     每秒令牌生成速率
     * @param capacity 最大容量
     */
    public TokenBucketLimiter(double rate, long capacity) {
        this(rate, capacity, DEFAULT_ACQUIRE_TIMEOUT, DEFAULT_MAX_QUEUE_LENGTH);
    }

    /**
     * 构造函数
     *
     * @param rate             每秒令牌生成速率
     * @param capacity         最大容量
     * @param acquireTimeout   获取超时时间（毫秒）
     * @param maxQueueLength   最大等待队列长度
     */
    public TokenBucketLimiter(double rate, long capacity, long acquireTimeout, int maxQueueLength) {
        if (rate <= 0) {
            throw new IllegalArgumentException("Rate must be positive: " + rate);
        }
        if (capacity <= 0) {
            throw new IllegalArgumentException("Capacity must be positive: " + capacity);
        }
        if (acquireTimeout <= 0) {
            throw new IllegalArgumentException("Acquire timeout must be positive: " + acquireTimeout);
        }
        if (maxQueueLength <= 0) {
            throw new IllegalArgumentException("Max queue length must be positive: " + maxQueueLength);
        }

        this.rate = rate;
        this.capacity = capacity;
        this.acquireTimeout = acquireTimeout;
        this.maxQueueLength = maxQueueLength;
        this.availableTokens = capacity;
        this.lastRefillTime = System.nanoTime();
        this.waitSemaphore = new Semaphore(0);
        this.circuitBreaker = new CircuitBreaker(maxQueueLength);
    }

    /**
     * 使用 try-with-resources 的令牌持有者
     */
    public class Token implements AutoCloseable {
        private final long tokens;
        private volatile boolean released = false;

        private Token(long tokens) {
            this.tokens = tokens;
        }

        public boolean isValid() {
            return !released;
        }

        @Override
        public void close() {
            if (!released) {
                synchronized (this) {
                    if (!released) {
                        // 令牌桶的令牌是消耗品，不需要返还
                        // 但我们可以在这里做一些清理工作
                        released = true;
                    }
                }
            }
        }
    }

    /**
     * 获取令牌（使用 try-with-resources 模式）
     *
     * @return 令牌持有者
     * @throws InterruptedException         如果线程被中断
     * @throws RejectedExecutionException   如果被熔断拒绝
     */
    public Token acquireToken() throws InterruptedException, RejectedExecutionException {
        return acquireToken(1, acquireTimeout, TimeUnit.MILLISECONDS);
    }

    /**
     * 获取令牌（带超时）
     *
     * @param tokens   令牌数量
     * @param timeout  超时时间
     * @param unit     时间单位
     * @return 令牌持有者
     * @throws InterruptedException         如果线程被中断
     * @throws RejectedExecutionException   如果被熔断拒绝
     */
    public Token acquireToken(long tokens, long timeout, TimeUnit unit) 
            throws InterruptedException, RejectedExecutionException {
        if (!started.get()) {
            throw new IllegalStateException("Limiter is not started");
        }
        if (tokens <= 0) {
            throw new IllegalArgumentException("Tokens must be positive: " + tokens);
        }
        if (tokens > capacity) {
            throw new IllegalArgumentException(
                "Tokens (" + tokens + ") exceeds capacity (" + capacity + ")");
        }

        long startTime = System.nanoTime();
        long timeoutNanos = unit.toNanos(timeout);
        long remainingNanos = timeoutNanos;

        while (true) {
            // 检查熔断降级
            int queueLength = waitSemaphore.getQueueLength();
            
            if (circuitBreaker.shouldReject(queueLength, capacity, availableTokens)) {
                rejectedCount.incrementAndGet();
                String reason = String.format(
                    "Circuit breaker open - queue: %d/%d, tokens: %d/%d",
                    queueLength, maxQueueLength, availableTokens, capacity);
                logger.warn("Rejecting request: {}", reason);
                throw new RejectedExecutionException(reason);
            }

            lock.lock();
            try {
                // 先补充令牌
                refill();

                // 检查是否有足够的令牌
                if (availableTokens >= tokens) {
                    availableTokens -= tokens;
                    acquiredCount.addAndGet(tokens);

                    if (logger.isDebugEnabled()) {
                        logger.debug("Acquired {} token(s). Available: {}, Used: {}, Queue: {}",
                            tokens, availableTokens, capacity - availableTokens, queueLength);
                    }

                    return new Token(tokens);
                }

                // 令牌不足，需要等待
                long waitTime = calculateWaitTime(tokens);

                // 如果等待时间超过剩余超时时间，返回超时
                if (waitTime > remainingNanos) {
                    timeoutCount.incrementAndGet();
                    throw new TimeoutException(String.format(
                        "Failed to acquire token after %d %s. Available: %d/%d, Queue: %d",
                        timeout, unit, availableTokens, capacity, queueLength));
                }

            } finally {
                lock.unlock();
            }

            // 等待一段时间后重试
            long waitMs = 10;
            TimeUnit.MILLISECONDS.sleep(waitMs);
            remainingNanos -= TimeUnit.MILLISECONDS.toNanos(waitMs);

            // 检查超时
            if (remainingNanos <= 0) {
                timeoutCount.incrementAndGet();
                throw new TimeoutException(String.format(
                    "Failed to acquire token after %d %s", timeout, unit));
            }

            // 检查中断
            if (Thread.currentThread().isInterrupted()) {
                interruptedCount.incrementAndGet();
                Thread.currentThread().interrupt();
                throw new InterruptedException("Interrupted while waiting for token");
            }
        }
    }

    /**
     * 执行任务（函数式编程 + 防御性资源回收）
     *
     * @param task  任务
     * @param <T>   返回类型
     * @param <E>   异常类型
     * @return 任务结果
     * @throws E                    任务抛出的异常
     * @throws InterruptedException  如果线程被中断
     */
    public <T, E extends Exception> T executeWithToken(CheckedSupplier<T, E> task) 
            throws E, InterruptedException {
        Objects.requireNonNull(task, "Task cannot be null");

        try (Token token = acquireToken()) {
            return task.get();
        }
    }

    /**
     * 执行任务（带超时的函数式版本）
     */
    public <T, E extends Exception> T executeWithToken(
            long tokens, long timeout, TimeUnit unit, CheckedSupplier<T, E> task) 
            throws E, InterruptedException {
        Objects.requireNonNull(task, "Task cannot be null");

        try (Token token = acquireToken(tokens, timeout, unit)) {
            return task.get();
        }
    }

    /**
     * 执行任务（Runnable版本）
     */
    public void executeWithToken(CheckedRunnable task) throws InterruptedException {
        Objects.requireNonNull(task, "Task cannot be null");

        try (Token token = acquireToken()) {
            task.run();
        }
    }

    /**
     * 尝试获取令牌（非阻塞）
     */
    public boolean tryAcquire() {
        return tryAcquire(1);
    }

    /**
     * 尝试获取令牌（非阻塞）
     */
    public boolean tryAcquire(long tokens) {
        if (!started.get()) {
            return false;
        }
        if (tokens <= 0) {
            throw new IllegalArgumentException("Tokens must be positive: " + tokens);
        }

        // 熔断检查
        if (circuitBreaker.shouldReject(
                waitSemaphore.getQueueLength(),
                capacity,
                availableTokens)) {
            rejectedCount.incrementAndGet();
            return false;
        }

        lock.lock();
        try {
            refill();
            if (availableTokens >= tokens) {
                availableTokens -= tokens;
                acquiredCount.addAndGet(tokens);
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 补充令牌
     */
    private void refill() {
        long now = System.nanoTime();
        if (lastRefillTime >= now) {
            return;
        }

        long elapsedNanos = now - lastRefillTime;
        double tokensToAdd = (elapsedNanos * rate) / 1_000_000_000.0;

        if (tokensToAdd > 0) {
            long tokensToAddLong = (long) tokensToAdd;
            availableTokens = Math.min(capacity, availableTokens + tokensToAddLong);
            lastRefillTime = now;

            if (logger.isTraceEnabled()) {
                logger.trace("Refilled {} tokens. Available: {}/{}",
                    tokensToAddLong, availableTokens, capacity);
            }
        }
    }

    /**
     * 计算等待时间
     */
    private long calculateWaitTime(long tokens) {
        long needed = tokens - availableTokens;
        if (needed <= 0) {
            return 0;
        }
        double secondsToWait = (double) needed / rate;
        return (long) (secondsToWait * 1_000_000_000);
    }

    /**
     * 获取可用令牌数
     */
    public long getAvailableTokens() {
        lock.lock();
        try {
            refill();
            return availableTokens;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 获取等待队列长度
     */
    public int getQueueLength() {
        return waitSemaphore.getQueueLength();
    }

    /**
     * 停止限流器
     */
    public void stop() {
        if (started.compareAndSet(true, false)) {
            logger.info("Token bucket limiter stopped. Stats: {}", getStatistics());
        }
    }

    /**
     * 获取统计信息
     */
    public Statistics getStatistics() {
        return new Statistics(
            rate,
            capacity,
            getAvailableTokens(),
            getQueueLength(),
            acquiredCount.get(),
            rejectedCount.get(),
            timeoutCount.get(),
            interruptedCount.get()
        );
    }

    /**
     * 重置统计
     */
    public void resetStatistics() {
        acquiredCount.set(0);
        rejectedCount.set(0);
        timeoutCount.set(0);
        interruptedCount.set(0);
    }

    public double getRate() {
        return rate;
    }

    public long getCapacity() {
        return capacity;
    }

    public long getAcquireTimeout() {
        return acquireTimeout;
    }

    public int getMaxQueueLength() {
        return maxQueueLength;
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
        private final double rate;
        private final long capacity;
        private final long availableTokens;
        private final int queueLength;
        private final long acquiredCount;
        private final long rejectedCount;
        private final long timeoutCount;
        private final long interruptedCount;

        public Statistics(double rate, long capacity, long availableTokens, int queueLength,
                          long acquiredCount, long rejectedCount, long timeoutCount, long interruptedCount) {
            this.rate = rate;
            this.capacity = capacity;
            this.availableTokens = availableTokens;
            this.queueLength = queueLength;
            this.acquiredCount = acquiredCount;
            this.rejectedCount = rejectedCount;
            this.timeoutCount = timeoutCount;
            this.interruptedCount = interruptedCount;
        }

        public double getRate() { return rate; }
        public long getCapacity() { return capacity; }
        public long getAvailableTokens() { return availableTokens; }
        public int getQueueLength() { return queueLength; }
        public long getAcquiredCount() { return acquiredCount; }
        public long getRejectedCount() { return rejectedCount; }
        public long getTimeoutCount() { return timeoutCount; }
        public long getInterruptedCount() { return interruptedCount; }

        @Override
        public String toString() {
            return String.format(
                "Statistics{rate=%.2f/sec, capacity=%d, available=%d, queue=%d, " +
                "acquired=%d, rejected=%d, timeout=%d, interrupted=%d}",
                rate, capacity, availableTokens, queueLength,
                acquiredCount, rejectedCount, timeoutCount, interruptedCount);
        }
    }

    /**
     * 限流器注册表
     */
    public static class LimiterRegistry {
        private final Map<String, TokenBucketLimiter> limiters = new ConcurrentHashMap<>();
        private final double defaultRate;
        private final long defaultCapacity;

        public LimiterRegistry() {
            this(DEFAULT_RATE, DEFAULT_CAPACITY);
        }

        public LimiterRegistry(double defaultRate, long defaultCapacity) {
            this.defaultRate = defaultRate;
            this.defaultCapacity = defaultCapacity;
        }

        public TokenBucketLimiter getOrCreate(String group) {
            return limiters.computeIfAbsent(group, k -> new TokenBucketLimiter(defaultRate, defaultCapacity));
        }

        public TokenBucketLimiter getOrCreate(String group, double rate, long capacity) {
            return limiters.computeIfAbsent(group, k -> new TokenBucketLimiter(rate, capacity));
        }

        public TokenBucketLimiter get(String group) {
            return limiters.get(group);
        }

        public void remove(String group) {
            TokenBucketLimiter limiter = limiters.remove(group);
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
            for (TokenBucketLimiter limiter : limiters.values()) {
                limiter.stop();
            }
            limiters.clear();
        }
    }
}
