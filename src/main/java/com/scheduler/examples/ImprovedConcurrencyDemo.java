package com.scheduler.examples;

import com.scheduler.concurrency.SemaphoreLimiter;
import com.scheduler.concurrency.TokenBucketLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 改进版并发控制演示
 * 
 * <p>展示以下特性：</p>
 * <ul>
 *   <li>1. try-with-resources + AutoCloseable 从根本上杜绝资源泄漏</li>
 *   <li>2. 函数式编程的包容性设计（支持受检异常）</li>
 *   <li>3. 熔断降级：队列过长时直接拒绝</li>
 *   <li>4. 正确的中断处理：保持中断状态传播</li>
 *   <li>5. 防御性资源回收：无论成功/异常都保证释放</li>
 * </ul>
 */
public class ImprovedConcurrencyDemo {
    private static final Logger logger = LoggerFactory.getLogger(ImprovedConcurrencyDemo.class);

    public static void main(String[] args) throws Exception {
        logger.info("=== Improved Concurrency Control Demo ===");
        logger.info("Today's date: 2026-04-28");

        // ==================== 演示1: try-with-resources 模式 ====================
        demoTryWithResources();

        // ==================== 演示2: 函数式编程（支持受检异常） ====================
        demoFunctionalProgramming();

        // ==================== 演示3: 熔断降级（队列过长拒绝） ====================
        demoCircuitBreaker();

        // ==================== 演示4: 正确的中断处理 ====================
        demoInterruptionHandling();

        // ==================== 演示5: 防御性资源回收（异常场景） ====================
        demoDefensiveResourceRelease();

        logger.info("=== All Demos Completed ===");
    }

    /**
     * 演示1: try-with-resources + AutoCloseable
     * 
     * <p>关键优势：</p>
     * <ul>
     *   <li>无论正常返回、抛出受检异常、运行时异常、甚至 Error</li>
     *   <li>Permit.close() 都会被自动调用</li>
     *   <li>从根本上杜绝资源泄漏风险</li>
     * </ul>
     */
    private static void demoTryWithResources() {
        logger.info("\n=== Demo 1: try-with-resources + AutoCloseable ===");

        SemaphoreLimiter limiter = new SemaphoreLimiter(2);

        logger.info("Max concurrency: 2");
        logger.info("Available permits: {}", limiter.availablePermits());

        // 场景1: 正常执行
        logger.info("\n--- Scenario 1: Normal Execution ---");
        try (SemaphoreLimiter.Permit permit = limiter.acquirePermit()) {
            logger.info("Acquired permit. Available: {}", limiter.availablePermits());
            logger.info("Doing some work...");
            Thread.sleep(100);
            logger.info("Work completed");
        } catch (Exception e) {
            logger.error("Error: {}", e.getMessage());
        }
        logger.info("After try-with-resources. Available: {}", limiter.availablePermits());

        // 场景2: 抛出运行时异常
        logger.info("\n--- Scenario 2: RuntimeException ---");
        try {
            try (SemaphoreLimiter.Permit permit = limiter.acquirePermit()) {
                logger.info("Acquired permit. Available: {}", limiter.availablePermits());
                logger.info("About to throw RuntimeException...");
                throw new RuntimeException("Oops! Something went wrong");
            }
        } catch (RuntimeException e) {
            logger.info("Caught RuntimeException: {}", e.getMessage());
        } catch (Exception e) {
            logger.error("Unexpected error: {}", e.getMessage());
        }
        logger.info("After exception. Available: {}", limiter.availablePermits());
        logger.info("  -> Permit was STILL released automatically!");

        // 场景3: 抛出受检异常
        logger.info("\n--- Scenario 3: Checked Exception ---");
        try {
            try (SemaphoreLimiter.Permit permit = limiter.acquirePermit()) {
                logger.info("Acquired permit. Available: {}", limiter.availablePermits());
                logger.info("About to throw checked exception...");
                throw new IOException("IO Error");
            }
        } catch (IOException e) {
            logger.info("Caught IOException: {}", e.getMessage());
        } catch (Exception e) {
            logger.error("Unexpected error: {}", e.getMessage());
        }
        logger.info("After checked exception. Available: {}", limiter.availablePermits());
        logger.info("  -> Permit was STILL released automatically!");

        logger.info("\n  Key Insight:");
        logger.info("  - try-with-resources ensures release() is called in ALL cases");
        logger.info("  - No more try-finally boilerplate");
        logger.info("  - No more resource leaks from forgotten release()");
    }

    /**
     * 演示2: 函数式编程（支持受检异常）
     * 
     * <p>关键优势：</p>
     * <ul>
     *   <li>支持函数式编程风格</li>
     *   <li>可以抛出受检异常（不像 Supplier 只能抛 RuntimeException）</li>
     *   <li>编译器会强制检查异常处理</li>
     * </ul>
     */
    private static void demoFunctionalProgramming() {
        logger.info("\n=== Demo 2: Functional Programming with Checked Exceptions ===");

        SemaphoreLimiter semaphoreLimiter = new SemaphoreLimiter(5);
        TokenBucketLimiter tokenLimiter = new TokenBucketLimiter(10.0, 100);

        logger.info("\n--- Scenario 1: Lambda with Checked Exception ---");
        
        // 传统方式（不支持受检异常）：
        // Supplier<String> s = () -> { throw new IOException(); }; // 编译错误！

        // 改进方式（支持受检异常）：
        try {
            String result = semaphoreLimiter.executeWithPermit(() -> {
                // 可以抛出受检异常！
                if (Math.random() < 0) {
                    throw new IOException("Simulated IO error");
                }
                return "Result from protected code";
            });
            logger.info("Result: {}", result);
        } catch (IOException e) {
            logger.info("Caught IOException (as expected): {}", e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.info("Interrupted");
        }

        logger.info("\n--- Scenario 2: Chained Functional Calls ---");
        
        try {
            // 嵌套限流：先信号量，再令牌桶
            String result = semaphoreLimiter.executeWithPermit(() -> {
                logger.info("Inside semaphore protection");
                
                return tokenLimiter.executeWithToken(() -> {
                    logger.info("Inside token bucket protection");
                    return "Protected by both semaphore and token bucket";
                });
            });
            logger.info("Final result: {}", result);
        } catch (Exception e) {
            logger.error("Error: {}", e.getMessage());
        }

        logger.info("\n  Key Insight:");
        logger.info("  - CheckedSupplier<T, E> allows throwing checked exceptions");
        logger.info("  - Compiler enforces exception handling");
        logger.info("  - Can chain multiple protected calls");
    }

    /**
     * 演示3: 熔断降级
     * 
     * <p>关键优势：</p>
     * <ul>
     *   <li>队列过长时直接拒绝，而非让线程无限等待</li>
     *   <li>防止系统雪崩</li>
     *   <li>快速失败，让调用者知道系统负载过高</li>
     * </ul>
     */
    private static void demoCircuitBreaker() throws Exception {
        logger.info("\n=== Demo 3: Circuit Breaker (Reject on Long Queue) ===");

        int maxConcurrency = 2;
        int maxQueueLength = 3;
        
        // 创建一个严格的限流器：并发=2，队列=3
        SemaphoreLimiter limiter = new SemaphoreLimiter(
                maxConcurrency,      // 最大并发
                1000,                 // 获取超时（毫秒）
                false,                // 非公平
                maxQueueLength        // 最大队列长度
        );

        logger.info("Config: maxConcurrency={}, maxQueueLength={}", maxConcurrency, maxQueueLength);
        logger.info("Starting 10 concurrent tasks...");

        ExecutorService executor = Executors.newFixedThreadPool(10);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(10);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger rejectedCount = new AtomicInteger(0);
        AtomicInteger timeoutCount = new AtomicInteger(0);

        for (int i = 0; i < 10; i++) {
            final int taskId = i;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    
                    try (SemaphoreLimiter.Permit permit = limiter.acquirePermit()) {
                        logger.info("Task {}: Acquired permit, working...", taskId);
                        Thread.sleep(500);  // 模拟工作
                        successCount.incrementAndGet();
                        logger.info("Task {}: Done", taskId);
                    }
                    
                } catch (SemaphoreLimiter.RejectedExecutionException e) {
                    logger.info("Task {}: REJECTED (circuit breaker) - {}", taskId, e.getMessage());
                    rejectedCount.incrementAndGet();
                } catch (SemaphoreLimiter.TimeoutException e) {
                    logger.info("Task {}: TIMEOUT - {}", taskId, e.getMessage());
                    timeoutCount.incrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    logger.info("Task {}: Interrupted", taskId);
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        // 同时启动所有任务
        Thread.sleep(100);
        startLatch.countDown();

        // 等待完成
        doneLatch.await(15, TimeUnit.SECONDS);
        executor.shutdown();

        logger.info("\n--- Results ---");
        logger.info("Success: {}", successCount.get());
        logger.info("Rejected (circuit breaker): {}", rejectedCount.get());
        logger.info("Timeout: {}", timeoutCount.get());
        
        SemaphoreLimiter.Statistics stats = limiter.getStatistics();
        logger.info("\nLimiter Stats:");
        logger.info("  Acquired: {}", stats.getAcquiredCount());
        logger.info("  Released: {}", stats.getReleasedCount());
        logger.info("  Rejected: {}", stats.getRejectedCount());
        logger.info("  Timeout: {}", stats.getTimeoutCount());

        logger.info("\n  Key Insight:");
        logger.info("  - When queue is full, requests are REJECTED immediately");
        logger.info("  - No infinite waiting, no thread starvation");
        logger.info("  - Caller gets clear signal: 'system is busy'");
        logger.info("  - Prevents cascading failures (system avalanche)");
    }

    /**
     * 演示4: 正确的中断处理
     * 
     * <p>关键优势：</p>
     * <ul>
     *   <li>捕获 InterruptedException 后，保持中断状态</li>
     *   <li>让上层调用者知道线程被中断</li>
     *   <li>避免中断状态丢失</li>
     * </ul>
     */
    private static void demoInterruptionHandling() throws Exception {
        logger.info("\n=== Demo 4: Proper Interruption Handling ===");

        SemaphoreLimiter limiter = new SemaphoreLimiter(1);

        logger.info("\n--- Scenario: Interrupt a thread waiting for permit ---");

        // 创建一个线程，它会在获取许可证时阻塞
        CountDownLatch taskStarted = new CountDownLatch(1);
        CountDownLatch taskDone = new CountDownLatch(1);
        AtomicBoolean interruptStatusPreserved = new AtomicBoolean(false);

        Thread taskThread = new Thread(() -> {
            try {
                // 先获取唯一的许可证，让其他线程等待
                try (SemaphoreLimiter.Permit permit = limiter.acquirePermit()) {
                    taskStarted.countDown();
                    
                    // 长时间占用许可证
                    Thread.sleep(5000);
                }
                
            } catch (InterruptedException e) {
                // 正确做法：保持中断状态
                Thread.currentThread().interrupt();
                logger.info("Task thread: Caught InterruptedException, re-interrupted self");
                
            } finally {
                // 检查中断状态是否被保留
                interruptStatusPreserved.set(Thread.currentThread().isInterrupted());
                taskDone.countDown();
            }
        });

        // 启动任务线程（它会获取并持有许可证）
        taskThread.start();
        taskStarted.await();

        logger.info("Task thread is holding permit, now interrupting it...");
        
        // 中断任务线程
        taskThread.interrupt();
        
        // 等待任务线程完成
        taskDone.await();
        taskThread.join();

        logger.info("Task thread completed");
        logger.info("Interrupt status preserved: {}", interruptStatusPreserved.get());

        if (interruptStatusPreserved.get()) {
            logger.info("  ✓ CORRECT: Interrupt status was preserved");
        } else {
            logger.info("  ✗ WRONG: Interrupt status was lost");
        }

        logger.info("\n  Key Insight:");
        logger.info("  - When catching InterruptedException, call Thread.currentThread().interrupt()");
        logger.info("  - This preserves the interrupt status for upper layers");
        logger.info("  - Don't swallow interrupts - that breaks the interruption contract");
        logger.info("  - Correct pattern:");
        logger.info("    catch (InterruptedException e) {");
        logger.info("        Thread.currentThread().interrupt(); // preserve interrupt");
        logger.info("        // cleanup or rethrow");
        logger.info("    }");
    }

    /**
     * 演示5: 防御性资源回收（异常场景）
     * 
     * <p>关键优势：</p>
     * <ul>
     *   <li>无论哪种异常，资源都被释放</li>
     *   <li>包括：Error、RuntimeException、受检异常</li>
     *   <li>双重检查锁防止重复释放</li>
     * </ul>
     */
    private static void demoDefensiveResourceRelease() throws Exception {
        logger.info("\n=== Demo 5: Defensive Resource Release (All Exception Types) ===");

        SemaphoreLimiter limiter = new SemaphoreLimiter(1);
        
        logger.info("Initial available permits: {}", limiter.availablePermits());

        List<Throwable> exceptions = new ArrayList<>();
        exceptions.add(new RuntimeException("Runtime exception"));
        exceptions.add(new IOException("Checked exception"));
        exceptions.add(new Error("Error"));
        exceptions.add(new InterruptedException("Interrupted"));

        for (Throwable throwable : exceptions) {
            logger.info("\n--- Testing with: {} ---", throwable.getClass().getSimpleName());
            logger.info("Before: available={}", limiter.availablePermits());

            try {
                try (SemaphoreLimiter.Permit permit = limiter.acquirePermit()) {
                    logger.info("  Acquired: available={}", limiter.availablePermits());
                    
                    // 抛出不同类型的异常
                    if (throwable instanceof RuntimeException) {
                        throw (RuntimeException) throwable;
                    } else if (throwable instanceof IOException) {
                        throw (IOException) throwable;
                    } else if (throwable instanceof Error) {
                        throw (Error) throwable;
                    } else if (throwable instanceof InterruptedException) {
                        throw (InterruptedException) throwable;
                    }
                }
            } catch (Throwable t) {
                logger.info("  Caught: {}", t.getMessage());
            }

            logger.info("After:  available={}", limiter.availablePermits());
            
            if (limiter.availablePermits() == 1) {
                logger.info("  ✓ Permit was released!");
            } else {
                logger.info("  ✗ Permit was NOT released (LEAK!)");
            }
        }

        logger.info("\n  Key Insight:");
        logger.info("  - AutoCloseable + try-with-resources handles ALL cases");
        logger.info("  - Even Error (which usually bypasses cleanup) is handled");
        logger.info("  - Permit.close() has synchronized double-check");
        logger.info("  - No way to leak resources with this pattern");

        // 验证最终状态
        logger.info("\nFinal state:");
        SemaphoreLimiter.Statistics stats = limiter.getStatistics();
        logger.info("  Acquired: {}", stats.getAcquiredCount());
        logger.info("  Released: {}", stats.getReleasedCount());
        
        if (stats.getAcquiredCount() == stats.getReleasedCount()) {
            logger.info("  ✓ Perfect balance: all permits released");
        } else {
            logger.info("  ✗ Imbalance: {} acquired, {} released", 
                    stats.getAcquiredCount(), stats.getReleasedCount());
        }
    }
}
