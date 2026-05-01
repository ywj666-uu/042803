package com.scheduler;

import com.scheduler.alert.AlertHandler;
import com.scheduler.alert.AlertManager;
import com.scheduler.circuit.CircuitBreaker;
import com.scheduler.concurrency.SemaphoreLimiter;
import com.scheduler.concurrency.TokenBucketLimiter;
import com.scheduler.kernel.*;
import com.scheduler.store.JobStore;
import com.scheduler.store.JobStoreConfig;
import com.scheduler.store.MemoryJobStore;
import com.scheduler.timing.HashedWheelTimer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 企业级任务调度器
 * 
 * <p>改进设计：</p>
 * <ul>
 *   <li>函数式包容性设计：支持 try-with-resources + AutoCloseable</li>
 *   <li>防御性资源回收：无论成功/异常都保证释放</li>
 *   <li>熔断降级：队列过长时直接拒绝</li>
 *   <li>正确的中断处理：保持中断状态传播</li>
 * </ul>
 */
public class EnterpriseTaskScheduler {
    private static final Logger logger = LoggerFactory.getLogger(EnterpriseTaskScheduler.class);

    /** 调度器名称 */
    private final String name;

    /** 调度器实例ID */
    private final String instanceId;

    /** 任务存储 */
    private final JobStore jobStore;

    /** 时间轮定时器 */
    private final HashedWheelTimer timer;

    /** 任务执行器 */
    private final ExecutorService executor;

    /** 信号量限流器 */
    private final SemaphoreLimiter.LimiterRegistry semaphoreRegistry;

    /** 令牌桶限流器 */
    private final TokenBucketLimiter.LimiterRegistry tokenBucketRegistry;

    /** 熔断器注册表 */
    private final CircuitBreaker.CircuitBreakerRegistry circuitBreakerRegistry;

    /** 告警管理器 */
    private final AlertManager alertManager;

    /** 启动状态 */
    private final AtomicBoolean started = new AtomicBoolean(false);

    /** 关闭状态 */
    private final AtomicBoolean shutdown = new AtomicBoolean(false);

    /** 调度线程 */
    private ScheduledExecutorService schedulerExecutor;

    /** 正在执行的任务映射 */
    private final ConcurrentMap<JobKey, RunningJobContext> runningJobs = new ConcurrentHashMap<>();

    /** 统计信息 */
    private final AtomicLong submittedCount = new AtomicLong(0);
    private final AtomicLong completedCount = new AtomicLong(0);
    private final AtomicLong failedCount = new AtomicLong(0);

    /** 默认并发数 */
    private static final int DEFAULT_CONCURRENCY = 20;

    /** 默认速率 */
    private static final double DEFAULT_RATE = 100.0;

    // ==================== 构建器 ====================

    public static class Builder {
        private String name = "EnterpriseTaskScheduler";
        private String instanceId = UUID.randomUUID().toString();
        private JobStore jobStore;
        private int concurrency = DEFAULT_CONCURRENCY;
        private double rate = DEFAULT_RATE;
        private List<AlertHandler> alertHandlers = new ArrayList<>();
        private boolean asyncAlerts = true;

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder instanceId(String instanceId) {
            this.instanceId = instanceId;
            return this;
        }

        public Builder jobStore(JobStore jobStore) {
            this.jobStore = jobStore;
            return this;
        }

        public Builder concurrency(int concurrency) {
            this.concurrency = concurrency;
            return this;
        }

        public Builder rate(double rate) {
            this.rate = rate;
            return this;
        }

        public Builder addAlertHandler(AlertHandler handler) {
            this.alertHandlers.add(handler);
            return this;
        }

        public Builder asyncAlerts(boolean asyncAlerts) {
            this.asyncAlerts = asyncAlerts;
            return this;
        }

        public EnterpriseTaskScheduler build() {
            return new EnterpriseTaskScheduler(this);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    // ==================== 构造函数 ====================

    private EnterpriseTaskScheduler(Builder builder) {
        this.name = builder.name;
        this.instanceId = builder.instanceId;

        // 初始化任务存储
        if (builder.jobStore != null) {
            this.jobStore = builder.jobStore;
        } else {
            this.jobStore = new MemoryJobStore();
            try {
                JobStoreConfig config = new JobStoreConfig();
                config.setInstanceId(instanceId);
                config.setInstanceName(name);
                this.jobStore.initialize(config);
            } catch (Exception e) {
                logger.warn("Failed to initialize default job store", e);
            }
        }

        // 初始化时间轮
        this.timer = new HashedWheelTimer(
                r -> {
                    Thread t = new Thread(r, name + "-timer");
                    t.setDaemon(true);
                    return t;
                },
                100, TimeUnit.MILLISECONDS,
                512
        );

        // 初始化执行器
        this.executor = new ThreadPoolExecutor(
                builder.concurrency / 2,
                builder.concurrency,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(),
                r -> {
                    Thread t = new Thread(r, name + "-worker-" + System.currentTimeMillis());
                    t.setDaemon(true);
                    return t;
                }
        );

        // 初始化限流器
        this.semaphoreRegistry = new SemaphoreLimiter.LimiterRegistry(builder.concurrency);
        this.tokenBucketRegistry = new TokenBucketLimiter.LimiterRegistry(builder.rate, builder.concurrency * 10L);

        // 初始化熔断器
        this.circuitBreakerRegistry = new CircuitBreaker.CircuitBreakerRegistry();

        // 初始化告警管理器
        this.alertManager = new AlertManager(builder.asyncAlerts);
        for (AlertHandler handler : builder.alertHandlers) {
            this.alertManager.addHandler(handler);
        }

        logger.info("EnterpriseTaskScheduler created: name={}, instanceId={}", name, instanceId);
    }

    // ==================== 生命周期管理 ====================

    /**
     * 启动调度器
     */
    public void start() {
        if (!started.compareAndSet(false, true)) {
            logger.warn("Scheduler {} is already started", name);
            return;
        }

        logger.info("Starting scheduler: {}", name);

        try {
            if (!jobStore.isStarted()) {
                jobStore.start();
            }
            timer.start();
            alertManager.start();

            schedulerExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, name + "-scheduler");
                t.setDaemon(true);
                return t;
            });

            schedulerExecutor.scheduleAtFixedRate(
                    this::processScheduledJobs,
                    0,
                    1,
                    TimeUnit.SECONDS
            );

            logger.info("Scheduler {} started successfully", name);

        } catch (Exception e) {
            started.set(false);
            logger.error("Failed to start scheduler: {}", name, e);
            throw new RuntimeException("Failed to start scheduler", e);
        }
    }

    /**
     * 关闭调度器
     */
    public void shutdown() {
        if (!shutdown.compareAndSet(false, true)) {
            logger.warn("Scheduler {} is already shutdown", name);
            return;
        }

        logger.info("Shutting down scheduler: {}", name);

        try {
            if (schedulerExecutor != null && !schedulerExecutor.isShutdown()) {
                schedulerExecutor.shutdown();
                schedulerExecutor.awaitTermination(30, TimeUnit.SECONDS);
            }

            timer.stop();

            if (!executor.isShutdown()) {
                executor.shutdown();
                executor.awaitTermination(60, TimeUnit.SECONDS);
            }

            alertManager.stop();
            jobStore.shutdown();

            started.set(false);
            logger.info("Scheduler {} shutdown complete", name);

        } catch (Exception e) {
            logger.error("Error during scheduler shutdown: {}", name, e);
        }
    }

    // ==================== 任务调度接口 ====================

    /**
     * 提交任务立即执行
     */
    public Future<JobExecutionResult> submit(JobDetail jobDetail) {
        checkStarted();
        return schedule(jobDetail, null, 0, TimeUnit.MILLISECONDS);
    }

    /**
     * 调度延迟任务
     */
    public Future<JobExecutionResult> schedule(JobDetail jobDetail, long delay, TimeUnit unit) {
        return schedule(jobDetail, null, delay, unit);
    }

    /**
     * 调度任务
     */
    public Future<JobExecutionResult> schedule(JobDetail jobDetail, Trigger trigger, 
                                                 long delay, TimeUnit unit) {
        checkStarted();

        if (jobDetail == null) {
            throw new IllegalArgumentException("JobDetail cannot be null");
        }

        JobKey jobKey = jobDetail.getKey();
        submittedCount.incrementAndGet();

        logger.debug("Scheduling job: {}, delay: {} {}", jobKey, delay, unit);

        try {
            jobStore.storeJob(jobDetail, true);
        } catch (Exception e) {
            logger.error("Failed to store job: {}", jobKey, e);
            throw new RuntimeException("Failed to store job", e);
        }

        CompletableFuture<JobExecutionResult> future = new CompletableFuture<>();

        Runnable task = () -> executeJob(jobKey, future);

        if (delay > 0) {
            timer.newTimeout(timeout -> task.run(), delay, unit);
        } else {
            executor.submit(task);
        }

        return future;
    }

    // ==================== 任务执行（改进版） ====================

    /**
     * 执行任务
     * 
     * <p>改进设计：</p>
     * <ul>
     *   <li>使用 try-with-resources 确保资源释放</li>
     *   <li>无论成功/异常，都保证 release()</li>
     *   <li>熔断降级：队列过长时直接拒绝</li>
     *   <li>正确处理 InterruptedException</li>
     * </ul>
     */
    private void executeJob(JobKey jobKey, CompletableFuture<JobExecutionResult> future) {
        long startTime = System.nanoTime();
        String groupName = jobKey.getGroup();
        boolean semaphoreAcquired = false;

        try {
            // 1. 获取任务详情
            JobDetail jobDetail = jobStore.retrieveJob(jobKey);
            if (jobDetail == null) {
                logger.error("Job not found: {}", jobKey);
                future.completeExceptionally(new RuntimeException("Job not found: " + jobKey));
                return;
            }

            // 2. 获取信号量限流器（使用 try-with-resources）
            SemaphoreLimiter semaphoreLimiter = semaphoreRegistry.getOrCreate(groupName);
            SemaphoreLimiter.Permit semaphorePermit;

            try {
                semaphorePermit = semaphoreLimiter.acquirePermit();
                semaphoreAcquired = true;
            } catch (SemaphoreLimiter.RejectedExecutionException e) {
                // 熔断降级：被拒绝
                String msg = "Semaphore rejected job: " + jobKey + " - " + e.getMessage();
                logger.warn(msg);
                
                alertManager.alert(AlertHandler.AlertInfo.builder()
                        .jobKey(jobKey)
                        .jobName(jobDetail.getDescription())
                        .alertType(AlertHandler.AlertType.TASK_REJECTED)
                        .alertLevel(AlertHandler.AlertLevel.WARN)
                        .message(msg)
                        .build());

                future.completeExceptionally(e);
                return;
            } catch (SemaphoreLimiter.TimeoutException e) {
                String msg = "Semaphore timeout for job: " + jobKey + " - " + e.getMessage();
                logger.warn(msg);

                alertManager.alert(AlertHandler.AlertInfo.builder()
                        .jobKey(jobKey)
                        .jobName(jobDetail.getDescription())
                        .alertType(AlertHandler.AlertType.TASK_TIMEOUT)
                        .alertLevel(AlertHandler.AlertLevel.WARN)
                        .message(msg)
                        .build());

                future.completeExceptionally(e);
                return;
            } catch (InterruptedException e) {
                // 正确处理中断：保持中断状态
                Thread.currentThread().interrupt();
                String msg = "Interrupted while acquiring semaphore for job: " + jobKey;
                logger.info(msg);
                future.completeExceptionally(e);
                return;
            }

            // 3. 使用 try-with-resources 确保信号量被释放
            // 无论：
            // - 任务成功
            // - 任务抛出受检异常
            // - 任务抛出运行时异常
            // - 任务被中断
            // semaphorePermit.close() 都会被自动调用
            try (SemaphoreLimiter.Permit sp = semaphorePermit) {

                // 4. 获取令牌桶（同样使用 try-with-resources）
                TokenBucketLimiter tokenBucketLimiter = tokenBucketRegistry.getOrCreate(groupName);
                TokenBucketLimiter.Token tokenPermit;

                try {
                    tokenPermit = tokenBucketLimiter.acquireToken();
                } catch (TokenBucketLimiter.RejectedExecutionException e) {
                    String msg = "Token bucket rejected job: " + jobKey + " - " + e.getMessage();
                    logger.warn(msg);
                    
                    alertManager.alert(AlertHandler.AlertInfo.builder()
                            .jobKey(jobKey)
                            .jobName(jobDetail.getDescription())
                            .alertType(AlertHandler.AlertType.TASK_REJECTED)
                            .alertLevel(AlertHandler.AlertLevel.WARN)
                            .message(msg)
                            .build());

                    future.completeExceptionally(e);
                    return;
                } catch (TokenBucketLimiter.TimeoutException e) {
                    String msg = "Token bucket timeout for job: " + jobKey + " - " + e.getMessage();
                    logger.warn(msg);

                    alertManager.alert(AlertHandler.AlertInfo.builder()
                            .jobKey(jobKey)
                            .jobName(jobDetail.getDescription())
                            .alertType(AlertHandler.AlertType.TASK_TIMEOUT)
                            .alertLevel(AlertHandler.AlertLevel.WARN)
                            .message(msg)
                            .build());

                    future.completeExceptionally(e);
                    return;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    String msg = "Interrupted while acquiring token for job: " + jobKey;
                    logger.info(msg);
                    future.completeExceptionally(e);
                    return;
                }

                // 5. 使用 try-with-resources 确保令牌处理
                try (TokenBucketLimiter.Token tp = tokenPermit) {

                    // 6. 检查熔断器
                    CircuitBreaker circuitBreaker = circuitBreakerRegistry.getOrCreate(groupName);
                    if (!circuitBreaker.tryAcquire()) {
                        String msg = "Circuit breaker is open for group: " + groupName;
                        logger.warn(msg);

                        alertManager.alertCircuitOpen(groupName, circuitBreaker.getFailureRate());

                        future.completeExceptionally(
                                new CircuitBreaker.CircuitBreakerException(msg, circuitBreaker.getState()));
                        return;
                    }

                    // 7. 执行任务
                    try {
                        RunningJobContext context = new RunningJobContext(
                                jobKey,
                                jobDetail,
                                System.currentTimeMillis(),
                                Thread.currentThread()
                        );
                        runningJobs.put(jobKey, context);

                        Job job = jobDetail.getJobInstance();

                        JobExecutionContext executionContext = new JobExecutionContext(
                                jobDetail,
                                null,
                                new Date(),
                                new Date(),
                                null,
                                null,
                                0
                        );

                        long jobStartTime = System.nanoTime();
                        job.execute(executionContext);
                        long jobExecutionTime = System.nanoTime() - jobStartTime;

                        circuitBreaker.recordSuccess(jobExecutionTime);

                        JobExecutionResult result = JobExecutionResult.newResult()
                                .forJob(jobKey)
                                .success()
                                .executionTime(jobExecutionTime / 1_000_000)
                                .build();

                        jobStore.storeJobExecutionResult(jobKey, result);

                        future.complete(result);
                        completedCount.incrementAndGet();

                        logger.info("Job {} completed successfully in {}ms", 
                                jobKey, jobExecutionTime / 1_000_000);

                    } catch (Exception e) {
                        long jobExecutionTime = System.nanoTime() - startTime;
                        circuitBreaker.recordFailure(jobExecutionTime);

                        JobExecutionResult result = JobExecutionResult.newResult()
                                .forJob(jobKey)
                                .failure(e)
                                .executionTime(jobExecutionTime / 1_000_000)
                                .build();

                        jobStore.storeJobExecutionResult(jobKey, result);

                        alertManager.alertTaskFailure(
                                jobKey,
                                jobDetail.getDescription(),
                                "Job execution failed: " + e.getMessage(),
                                e,
                                jobExecutionTime / 1_000_000,
                                0
                        );

                        future.completeExceptionally(e);
                        failedCount.incrementAndGet();

                        logger.error("Job {} execution failed", jobKey, e);

                        // 如果是中断异常，保持中断状态
                        if (e instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                        }

                    } finally {
                        runningJobs.remove(jobKey);
                    }
                }
            }

        } catch (Exception e) {
            logger.error("Error executing job: {}", jobKey, e);
            future.completeExceptionally(e);

            // 如果是中断异常，保持中断状态
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * 处理定时任务
     */
    private void processScheduledJobs() {
        try {
            // 这里可以集成JobStore的触发器处理
        } catch (Exception e) {
            logger.error("Error processing scheduled jobs", e);
        }
    }

    // ==================== 任务管理 ====================

    /**
     * 取消任务
     */
    public boolean cancelJob(JobKey jobKey, boolean mayInterruptIfRunning) {
        checkStarted();

        RunningJobContext context = runningJobs.get(jobKey);
        if (context != null) {
            if (mayInterruptIfRunning) {
                context.thread.interrupt();
                logger.info("Interrupted running job: {}", jobKey);
            }
            runningJobs.remove(jobKey);
        }

        try {
            return jobStore.removeJob(jobKey);
        } catch (Exception e) {
            logger.error("Failed to cancel job: {}", jobKey, e);
            return false;
        }
    }

    /**
     * 获取任务状态
     */
    public JobStatus getJobStatus(JobKey jobKey) {
        if (runningJobs.containsKey(jobKey)) {
            return JobStatus.RUNNING;
        }

        try {
            if (jobStore.checkExists(jobKey)) {
                return JobStatus.SCHEDULED;
            }
        } catch (Exception e) {
            logger.error("Error checking job status: {}", jobKey, e);
        }

        return JobStatus.UNKNOWN;
    }

    /**
     * 获取正在运行的任务
     */
    public Set<JobKey> getRunningJobs() {
        return new HashSet<>(runningJobs.keySet());
    }

    /**
     * 获取统计信息
     */
    public Statistics getStatistics() {
        return new Statistics(
                name,
                instanceId,
                started.get(),
                shutdown.get(),
                submittedCount.get(),
                completedCount.get(),
                failedCount.get(),
                runningJobs.size(),
                semaphoreRegistry.getGroups().size(),
                circuitBreakerRegistry.getNames().size()
        );
    }

    // ==================== 访问器 ====================

    public String getName() {
        return name;
    }

    public String getInstanceId() {
        return instanceId;
    }

    public JobStore getJobStore() {
        return jobStore;
    }

    public SemaphoreLimiter.LimiterRegistry getSemaphoreRegistry() {
        return semaphoreRegistry;
    }

    public TokenBucketLimiter.LimiterRegistry getTokenBucketRegistry() {
        return tokenBucketRegistry;
    }

    public CircuitBreaker.CircuitBreakerRegistry getCircuitBreakerRegistry() {
        return circuitBreakerRegistry;
    }

    public AlertManager getAlertManager() {
        return alertManager;
    }

    public boolean isStarted() {
        return started.get();
    }

    public boolean isShutdown() {
        return shutdown.get();
    }

    // ==================== 辅助方法 ====================

    private void checkStarted() {
        if (!started.get()) {
            throw new IllegalStateException("Scheduler is not started");
        }
        if (shutdown.get()) {
            throw new IllegalStateException("Scheduler is shutdown");
        }
    }

    /**
     * 运行中任务上下文
     */
    private static class RunningJobContext {
        final JobKey jobKey;
        final JobDetail jobDetail;
        final long startTime;
        final Thread thread;

        RunningJobContext(JobKey jobKey, JobDetail jobDetail, long startTime, Thread thread) {
            this.jobKey = jobKey;
            this.jobDetail = jobDetail;
            this.startTime = startTime;
            this.thread = thread;
        }
    }

    /**
     * 任务状态
     */
    public enum JobStatus {
        UNKNOWN,
        SCHEDULED,
        RUNNING,
        COMPLETED,
        FAILED,
        CANCELLED
    }

    /**
     * 统计信息
     */
    public static class Statistics {
        private final String name;
        private final String instanceId;
        private final boolean started;
        private final boolean shutdown;
        private final long submittedCount;
        private final long completedCount;
        private final long failedCount;
        private final int runningCount;
        private final int semaphoreGroupCount;
        private final int circuitBreakerCount;

        public Statistics(String name, String instanceId, boolean started, boolean shutdown,
                          long submittedCount, long completedCount, long failedCount,
                          int runningCount, int semaphoreGroupCount, int circuitBreakerCount) {
            this.name = name;
            this.instanceId = instanceId;
            this.started = started;
            this.shutdown = shutdown;
            this.submittedCount = submittedCount;
            this.completedCount = completedCount;
            this.failedCount = failedCount;
            this.runningCount = runningCount;
            this.semaphoreGroupCount = semaphoreGroupCount;
            this.circuitBreakerCount = circuitBreakerCount;
        }

        public String getName() { return name; }
        public String getInstanceId() { return instanceId; }
        public boolean isStarted() { return started; }
        public boolean isShutdown() { return shutdown; }
        public long getSubmittedCount() { return submittedCount; }
        public long getCompletedCount() { return completedCount; }
        public long getFailedCount() { return failedCount; }
        public int getRunningCount() { return runningCount; }
        public int getSemaphoreGroupCount() { return semaphoreGroupCount; }
        public int getCircuitBreakerCount() { return circuitBreakerCount; }

        @Override
        public String toString() {
            return "Statistics{" +
                    "name='" + name + '\'' +
                    ", instanceId='" + instanceId + '\'' +
                    ", started=" + started +
                    ", shutdown=" + shutdown +
                    ", submittedCount=" + submittedCount +
                    ", completedCount=" + completedCount +
                    ", failedCount=" + failedCount +
                    ", runningCount=" + runningCount +
                    ", semaphoreGroupCount=" + semaphoreGroupCount +
                    ", circuitBreakerCount=" + circuitBreakerCount +
                    '}';
        }
    }
}
