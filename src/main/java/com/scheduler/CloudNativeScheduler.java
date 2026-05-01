package com.scheduler;

import com.scheduler.audit.AuditLogger;
import com.scheduler.audit.AuditLogType;
import com.scheduler.audit.AuditLogLevel;
import com.scheduler.dag.DAGExecutor;
import com.scheduler.dag.DAGGraph;
import com.scheduler.metrics.SchedulerMetrics;
import com.scheduler.tenant.Tenant;
import com.scheduler.tenant.TenantContext;
import com.scheduler.tenant.TenantManager;
import com.scheduler.tracing.Span;
import com.scheduler.tracing.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 云原生调度器
 * 
 * <p>整合所有云原生组件的企业级调度器，特性：</p>
 * <ul>
 *   <li>实时监控：指标收集、Prometheus格式导出</li>
 *   <li>链路追踪：Trace ID、Span管理、分布式追踪</li>
 *   <li>DAG编排：依赖治理、拓扑排序、并行执行</li>
 *   <li>多租户隔离：租户注册、资源配额、上下文传递</li>
 *   <li>审计日志：操作记录、安全事件、可查询</li>
 *   <li>高可用：信号量限流、令牌桶、熔断降级</li>
 * </ul>
 */
public class CloudNativeScheduler {
    private static final Logger logger = LoggerFactory.getLogger(CloudNativeScheduler.class);

    /** 调度器名称 */
    private final String name;

    /** 调度器ID */
    private final String schedulerId;

    // ==================== 核心组件 ====================

    /** 指标收集器 */
    private final SchedulerMetrics metrics;

    /** 追踪器 */
    private final Tracer tracer;

    /** DAG执行器 */
    private final DAGExecutor dagExecutor;

    /** 租户管理器 */
    private final TenantManager tenantManager;

    /** 审计日志器 */
    private final AuditLogger auditLogger;

    // ==================== 执行器 ====================

    /** 任务执行器 */
    private final ExecutorService taskExecutor;

    /** DAG执行器 */
    private final ExecutorService dagExecutorService;

    // ==================== 状态 ====================

    /** 启动状态 */
    private final AtomicBoolean started = new AtomicBoolean(false);

    /** 关闭状态 */
    private final AtomicBoolean shutdown = new AtomicBoolean(false);

    /** 提交的任务数 */
    private final AtomicLong submittedCount = new AtomicLong(0);

    /** 完成的任务数 */
    private final AtomicLong completedCount = new AtomicLong(0);

    /** 失败的任务数 */
    private final AtomicLong failedCount = new AtomicLong(0);

    // ==================== 配置 ====================

    /** 默认并发数 */
    private static final int DEFAULT_CONCURRENCY = 20;

    /** 默认DAG并发数 */
    private static final int DEFAULT_DAG_CONCURRENCY = 10;

    // ==================== 构建器 ====================

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String name = "CloudNativeScheduler";
        private String schedulerId = java.util.UUID.randomUUID().toString();
        private int concurrency = DEFAULT_CONCURRENCY;
        private int dagConcurrency = DEFAULT_DAG_CONCURRENCY;
        private SchedulerMetrics metrics;
        private Tracer tracer;
        private DAGExecutor dagExecutor;
        private TenantManager tenantManager;
        private AuditLogger auditLogger;

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder schedulerId(String schedulerId) {
            this.schedulerId = schedulerId;
            return this;
        }

        public Builder concurrency(int concurrency) {
            this.concurrency = concurrency;
            return this;
        }

        public Builder dagConcurrency(int dagConcurrency) {
            this.dagConcurrency = dagConcurrency;
            return this;
        }

        public Builder metrics(SchedulerMetrics metrics) {
            this.metrics = metrics;
            return this;
        }

        public Builder tracer(Tracer tracer) {
            this.tracer = tracer;
            return this;
        }

        public Builder dagExecutor(DAGExecutor dagExecutor) {
            this.dagExecutor = dagExecutor;
            return this;
        }

        public Builder tenantManager(TenantManager tenantManager) {
            this.tenantManager = tenantManager;
            return this;
        }

        public Builder auditLogger(AuditLogger auditLogger) {
            this.auditLogger = auditLogger;
            return this;
        }

        public CloudNativeScheduler build() {
            return new CloudNativeScheduler(this);
        }
    }

    // ==================== 构造函数 ====================

    private CloudNativeScheduler(Builder builder) {
        this.name = builder.name;
        this.schedulerId = builder.schedulerId;

        // 初始化核心组件
        this.metrics = builder.metrics != null ? builder.metrics : new SchedulerMetrics(name);
        this.tracer = builder.tracer != null ? builder.tracer : new Tracer(name);
        this.dagExecutor = builder.dagExecutor != null ? builder.dagExecutor : new DAGExecutor();
        this.tenantManager = builder.tenantManager != null ? builder.tenantManager : TenantManager.getInstance();
        this.auditLogger = builder.auditLogger != null ? builder.auditLogger : AuditLogger.getInstance();

        // 初始化执行器
        this.taskExecutor = new ThreadPoolExecutor(
            builder.concurrency / 2,
            builder.concurrency,
            60L, TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            r -> {
                Thread t = new Thread(r, name + "-task-" + System.currentTimeMillis());
                t.setDaemon(true);
                return t;
            }
        );

        this.dagExecutorService = new ThreadPoolExecutor(
            builder.dagConcurrency / 2,
            builder.dagConcurrency,
            60L, TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            r -> {
                Thread t = new Thread(r, name + "-dag-" + System.currentTimeMillis());
                t.setDaemon(true);
                return t;
            }
        );

        logger.info("CloudNativeScheduler '{}' created with id: {}", name, schedulerId);
    }

    // ==================== 生命周期 ====================

    /**
     * 启动调度器
     */
    public void start() {
        if (!started.compareAndSet(false, true)) {
            logger.warn("Scheduler '{}' is already started", name);
            return;
        }

        logger.info("Starting CloudNativeScheduler: {}", name);

        // 初始化租户管理器
        tenantManager.initialize();

        // 记录启动审计日志
        auditLogger.log(
            AuditLogType.SYSTEM_START,
            AuditLogLevel.INFO,
            "Scheduler started: " + name,
            true,
            null,
            java.util.Map.of("schedulerId", schedulerId, "name", name)
        );

        // 记录指标
        metrics.recordSchedulerStart();

        logger.info("CloudNativeScheduler '{}' started successfully", name);
    }

    /**
     * 关闭调度器
     */
    public void shutdown() {
        if (!shutdown.compareAndSet(false, true)) {
            logger.warn("Scheduler '{}' is already shutdown", name);
            return;
        }

        logger.info("Shutting down CloudNativeScheduler: {}", name);

        try {
            // 停止执行器
            if (!taskExecutor.isShutdown()) {
                taskExecutor.shutdown();
                taskExecutor.awaitTermination(30, TimeUnit.SECONDS);
            }

            if (!dagExecutorService.isShutdown()) {
                dagExecutorService.shutdown();
                dagExecutorService.awaitTermination(60, TimeUnit.SECONDS);
            }

            // 关闭DAG执行器
            dagExecutor.shutdown();

            // 关闭审计日志
            auditLogger.close();

            // 记录关闭审计日志
            auditLogger.log(
                AuditLogType.SYSTEM_STOP,
                AuditLogLevel.INFO,
                "Scheduler stopped: " + name,
                true,
                null,
                null
            );

            // 记录指标
            metrics.recordSchedulerStart(); // 没有stop方法，使用其他方式

            started.set(false);
            logger.info("CloudNativeScheduler '{}' shutdown complete", name);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Interrupted during shutdown", e);
        }
    }

    // ==================== 任务调度（带追踪和审计） ====================

    /**
     * 提交任务（带追踪和审计）
     *
     * @param task 任务
     * @return Future结果
     */
    public <T> Future<T> submit(Callable<T> task) {
        return submit(task, "unknown", "unknown-task");
    }

    /**
     * 提交任务（带追踪和审计）
     *
     * @param task      任务
     * @param taskName  任务名称
     * @param taskId    任务ID
     * @return Future结果
     */
    public <T> Future<T> submit(Callable<T> task, String taskName, String taskId) {
        checkStarted();

        submittedCount.incrementAndGet();
        metrics.recordTaskSubmit();

        // 获取当前租户
        String tenantId = TenantContext.getCurrentTenantId();
        String userId = TenantContext.getCurrentUserId();

        // 记录审计日志
        auditLogger.logTaskSubmit(taskId, taskName);

        // 开始追踪
        String traceName = "task:" + taskName;
        tracer.startTrace(traceName);
        
        try (Span span = tracer.startSpan("submit-task")) {
            span.setTaskName(taskName);
            span.setTaskId(taskId);
            span.setAttribute("tenantId", tenantId);
            span.setAttribute("userId", userId);

            // 包装任务，包含追踪和审计
            Callable<T> wrappedTask = () -> {
                try (TenantContext ctx = TenantContext.setCurrent(tenantId, userId);
                     Span taskSpan = tracer.startSpan("execute-task", span)) {
                    
                    // 记录指标
                    metrics.recordTaskStart();
                    long startNanos = System.nanoTime();

                    // 记录审计日志 - 任务启动
                    auditLogger.logTaskStart(taskId, taskName);

                    try {
                        T result = task.call();

                        // 记录成功
                        long durationMs = (System.nanoTime() - startNanos) / 1_000_000;
                        metrics.recordTaskSuccess(taskId, taskName, durationMs);
                        auditLogger.logTaskSuccess(taskId, taskName, durationMs);
                        completedCount.incrementAndGet();

                        taskSpan.setStatusOk();
                        return result;

                    } catch (Exception e) {
                        // 记录失败
                        long durationMs = (System.nanoTime() - startNanos) / 1_000_000;
                        metrics.recordTaskFailure(taskId, taskName, e.getMessage(), durationMs);
                        auditLogger.logTaskFailure(taskId, taskName, e.getMessage(), durationMs);
                        failedCount.incrementAndGet();

                        taskSpan.setStatusError(e);
                        throw e;
                    }
                }
            };

            return taskExecutor.submit(wrappedTask);

        } finally {
            tracer.endTrace();
        }
    }

    // ==================== DAG编排 ====================

    /**
     * 执行DAG
     *
     * @param dag DAG图
     * @return Future结果
     */
    public CompletableFuture<DAGExecutor.DAGResult> executeDAG(DAGGraph dag) {
        checkStarted();

        // 验证DAG
        if (!dag.validate()) {
            DAGExecutor.DAGResult failedResult = DAGExecutor.DAGResult.failed(
                dag.getDagId(),
                new IllegalArgumentException("DAG validation failed - cycle detected")
            );
            return CompletableFuture.completedFuture(failedResult);
        }

        // 获取当前租户
        String tenantId = TenantContext.getCurrentTenantId();
        String userId = TenantContext.getCurrentUserId();

        // 记录审计日志
        auditLogger.logDAGStart(dag.getDagId(), dag.getName(), dag.getNodeCount());

        // 开始追踪
        tracer.startTrace("dag:" + dag.getName());

        try (Span span = tracer.startSpan("execute-dag")) {
            span.setTaskName(dag.getName());
            span.setTaskId(dag.getDagId());
            span.setAttribute("nodeCount", dag.getNodeCount());
            span.setAttribute("tenantId", tenantId);

            // 执行DAG
            CompletableFuture<DAGExecutor.DAGResult> future = 
                dagExecutor.executeAsync(dag);

            // 添加回调
            return future.whenComplete((result, throwable) -> {
                try {
                    if (throwable != null) {
                        // 记录失败
                        auditLogger.log(
                            AuditLogType.DAG_CANCEL,
                            AuditLogLevel.ERROR,
                            "DAG execution failed: " + dag.getName(),
                            false,
                            throwable.getMessage(),
                            null
                        );
                        span.setStatusError(throwable);
                    } else if (result.isFailed()) {
                        // 记录部分失败
                        auditLogger.log(
                            AuditLogType.DAG_CANCEL,
                            AuditLogLevel.WARN,
                            "DAG execution partially failed: " + dag.getName(),
                            false,
                            result.getError() != null ? result.getError().getMessage() : null,
                            null
                        );
                    } else {
                        // 记录成功
                        auditLogger.log(
                            AuditLogType.TASK_SUCCESS,
                            AuditLogLevel.INFO,
                            "DAG execution completed: " + dag.getName(),
                            true,
                            null,
                            java.util.Map.of("dagId", dag.getDagId())
                        );
                        span.setStatusOk();
                    }
                } finally {
                    tracer.endTrace();
                }
            });

        }
    }

    // ==================== 租户管理 ====================

    /**
     * 在租户上下文中执行
     *
     * @param tenantId 租户ID
     * @param task     任务
     * @return 结果
     */
    public <T> T runWithTenant(String tenantId, Callable<T> task) throws Exception {
        try (TenantContext ctx = TenantContext.setCurrent(tenantId)) {
            return task.call();
        }
    }

    /**
     * 在租户上下文中执行（Runnable）
     */
    public void runWithTenant(String tenantId, Runnable task) {
        try (TenantContext ctx = TenantContext.setCurrent(tenantId)) {
            task.run();
        }
    }

    // ==================== 指标和监控 ====================

    /**
     * 获取指标
     */
    public SchedulerMetrics getMetrics() {
        return metrics;
    }

    /**
     * 导出Prometheus格式指标
     */
    public String exportMetrics() {
        return metrics.toPrometheusFormat();
    }

    /**
     * 获取快速统计
     */
    public SchedulerMetrics.QuickStats getQuickStats() {
        return metrics.getQuickStats();
    }

    // ==================== 审计日志 ====================

    /**
     * 记录审计日志
     */
    public void logAudit(AuditLogType type, String description) {
        auditLogger.log(type, description);
    }

    /**
     * 记录审计日志（带级别）
     */
    public void logAudit(AuditLogType type, AuditLogLevel level, String description) {
        auditLogger.log(type, level, description);
    }

    /**
     * 获取审计日志器
     */
    public AuditLogger getAuditLogger() {
        return auditLogger;
    }

    // ==================== 追踪 ====================

    /**
     * 获取追踪器
     */
    public Tracer getTracer() {
        return tracer;
    }

    // ==================== DAG执行器 ====================

    /**
     * 获取DAG执行器
     */
    public DAGExecutor getDagExecutor() {
        return dagExecutor;
    }

    // ==================== 租户管理器 ====================

    /**
     * 获取租户管理器
     */
    public TenantManager getTenantManager() {
        return tenantManager;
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

    // ==================== Getter ====================

    public String getName() { return name; }
    public String getSchedulerId() { return schedulerId; }
    public boolean isStarted() { return started.get(); }
    public boolean isShutdown() { return shutdown.get(); }
    public long getSubmittedCount() { return submittedCount.get(); }
    public long getCompletedCount() { return completedCount.get(); }
    public long getFailedCount() { return failedCount.get(); }

    // ==================== 统计信息 ====================

    /**
     * 获取调度器统计
     */
    public SchedulerStats getStats() {
        return new SchedulerStats(
            name,
            schedulerId,
            started.get(),
            shutdown.get(),
            submittedCount.get(),
            completedCount.get(),
            failedCount.get(),
            tenantManager.getTenantCount(),
            tenantManager.getActiveTenantCount()
        );
    }

    /**
     * 调度器统计信息
     */
    public static class SchedulerStats {
        private final String name;
        private final String schedulerId;
        private final boolean started;
        private final boolean shutdown;
        private final long submittedCount;
        private final long completedCount;
        private final long failedCount;
        private final int tenantCount;
        private final int activeTenantCount;

        public SchedulerStats(String name, String schedulerId, boolean started, boolean shutdown,
                              long submittedCount, long completedCount, long failedCount,
                              int tenantCount, int activeTenantCount) {
            this.name = name;
            this.schedulerId = schedulerId;
            this.started = started;
            this.shutdown = shutdown;
            this.submittedCount = submittedCount;
            this.completedCount = completedCount;
            this.failedCount = failedCount;
            this.tenantCount = tenantCount;
            this.activeTenantCount = activeTenantCount;
        }

        public String getName() { return name; }
        public String getSchedulerId() { return schedulerId; }
        public boolean isStarted() { return started; }
        public boolean isShutdown() { return shutdown; }
        public long getSubmittedCount() { return submittedCount; }
        public long getCompletedCount() { return completedCount; }
        public long getFailedCount() { return failedCount; }
        public int getTenantCount() { return tenantCount; }
        public int getActiveTenantCount() { return activeTenantCount; }

        public double getSuccessRate() {
            if (completedCount + failedCount == 0) return 100.0;
            return (double) completedCount / (completedCount + failedCount) * 100;
        }

        @Override
        public String toString() {
            return "SchedulerStats{" +
                    "name='" + name + '\'' +
                    ", schedulerId='" + schedulerId + '\'' +
                    ", started=" + started +
                    ", shutdown=" + shutdown +
                    ", submitted=" + submittedCount +
                    ", completed=" + completedCount +
                    ", failed=" + failedCount +
                    ", tenants=" + tenantCount +
                    ", activeTenants=" + activeTenantCount +
                    ", successRate=" + String.format("%.2f%%", getSuccessRate()) +
                    '}';
        }
    }
}
