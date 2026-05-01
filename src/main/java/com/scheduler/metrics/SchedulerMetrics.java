package com.scheduler.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 调度器专用指标收集器
 * 
 * <p>预定义调度器相关的所有指标：</p>
 * <ul>
 *   <li>任务相关：提交数、执行数、成功数、失败数</li>
 *   <li>调度相关：调度延迟、触发次数</li>
 *   <li>资源相关：队列长度、活跃线程数</li>
 *   <li>限流器相关：拒绝数、超时数</li>
 *   <li>时间轮相关：槽位数、待执行任务数</li>
 * </ul>
 */
public class SchedulerMetrics {
    private static final Logger logger = LoggerFactory.getLogger(SchedulerMetrics.class);

    /** 指标前缀 */
    private static final String PREFIX = "scheduler_";

    /** 调度器名称 */
    private final String schedulerName;

    /** 指标注册表 */
    private final MetricRegistry registry;

    // ==================== Counter 指标 ====================

    /** 任务提交总数 */
    private final Counter tasksSubmitted;
    
    /** 任务执行总数 */
    private final Counter tasksExecuted;
    
    /** 任务成功总数 */
    private final Counter tasksSucceeded;
    
    /** 任务失败总数 */
    private final Counter tasksFailed;
    
    /** 任务取消总数 */
    private final Counter tasksCancelled;
    
    /** 任务超时总数 */
    private final Counter tasksTimedOut;
    
    /** 任务被拒绝总数 */
    private final Counter tasksRejected;
    
    /** 触发器触发总数 */
    private final Counter triggersFired;
    
    /** 调度器启动次数 */
    private final Counter schedulerStarts;
    
    /** 调度器停止次数 */
    private final Counter schedulerStops;

    // ==================== Gauge 指标 ====================

    /** 当前运行中任务数 */
    private final Gauge runningTasks;
    
    /** 当前排队任务数 */
    private final Gauge queuedTasks;
    
    /** 当前挂起任务数 */
    private final Gauge pausedTasks;
    
    /** 当前活跃线程数 */
    private final Gauge activeThreads;
    
    /** 时间轮待执行任务数 */
    private final Gauge wheelPendingTasks;
    
    /** 内存存储任务数 */
    private final Gauge storedJobs;
    
    /** 存储中触发器数 */
    private final Gauge storedTriggers;

    // ==================== Histogram 指标 ====================

    /** 任务执行延迟（从调度到开始执行） */
    private final Histogram schedulingLatency;
    
    /** 任务执行耗时 */
    private final Histogram executionDuration;
    
    /** 任务等待耗时 */
    private final Histogram waitDuration;

    // ==================== 内部追踪 ====================

    /** 运行中任务计数器 */
    private final AtomicLong runningCount = new AtomicLong(0);
    
    /** 排队任务计数器 */
    private final AtomicLong queuedCount = new AtomicLong(0);
    
    /** 挂起任务计数器 */
    private final AtomicLong pausedCount = new AtomicLong(0);

    /**
     * 构造函数
     *
     * @param schedulerName 调度器名称
     */
    public SchedulerMetrics(String schedulerName) {
        this(schedulerName, MetricRegistry.global());
    }

    /**
     * 构造函数
     *
     * @param schedulerName 调度器名称
     * @param registry      指标注册表
     */
    public SchedulerMetrics(String schedulerName, MetricRegistry registry) {
        this.schedulerName = schedulerName;
        this.registry = registry;

        // 注册 Counter 指标
        this.tasksSubmitted = registry.counter(
            PREFIX + "tasks_submitted_total",
            "Total number of tasks submitted to the scheduler"
        );

        this.tasksExecuted = registry.counter(
            PREFIX + "tasks_executed_total",
            "Total number of tasks executed"
        );

        this.tasksSucceeded = registry.counter(
            PREFIX + "tasks_succeeded_total",
            "Total number of tasks succeeded"
        );

        this.tasksFailed = registry.counter(
            PREFIX + "tasks_failed_total",
            "Total number of tasks failed"
        );

        this.tasksCancelled = registry.counter(
            PREFIX + "tasks_cancelled_total",
            "Total number of tasks cancelled"
        );

        this.tasksTimedOut = registry.counter(
            PREFIX + "tasks_timed_out_total",
            "Total number of tasks timed out"
        );

        this.tasksRejected = registry.counter(
            PREFIX + "tasks_rejected_total",
            "Total number of tasks rejected"
        );

        this.triggersFired = registry.counter(
            PREFIX + "triggers_fired_total",
            "Total number of triggers fired"
        );

        this.schedulerStarts = registry.counter(
            PREFIX + "scheduler_starts_total",
            "Total number of scheduler starts"
        );

        this.schedulerStops = registry.counter(
            PREFIX + "scheduler_stops_total",
            "Total number of scheduler stops"
        );

        // 注册 Gauge 指标（使用Supplier延迟获取）
        this.runningTasks = registry.register(
            PREFIX + "tasks_running",
            Gauge.builder(PREFIX + "tasks_running")
                .help("Number of currently running tasks")
                .supplier(runningCount::get)
                .label("scheduler", schedulerName)
                .build()
        );

        this.queuedTasks = registry.register(
            PREFIX + "tasks_queued",
            Gauge.builder(PREFIX + "tasks_queued")
                .help("Number of tasks currently in queue")
                .supplier(queuedCount::get)
                .label("scheduler", schedulerName)
                .build()
        );

        this.pausedTasks = registry.register(
            PREFIX + "tasks_paused",
            Gauge.builder(PREFIX + "tasks_paused")
                .help("Number of paused tasks")
                .supplier(pausedCount::get)
                .label("scheduler", schedulerName)
                .build()
        );

        this.activeThreads = registry.gauge(
            PREFIX + "active_threads",
            "Number of active worker threads"
        );

        this.wheelPendingTasks = registry.gauge(
            PREFIX + "wheel_pending_tasks",
            "Number of pending tasks in timing wheel"
        );

        this.storedJobs = registry.gauge(
            PREFIX + "stored_jobs",
            "Number of jobs stored in job store"
        );

        this.storedTriggers = registry.gauge(
            PREFIX + "stored_triggers",
            "Number of triggers stored in job store"
        );

        // 注册 Histogram 指标
        this.schedulingLatency = registry.register(
            PREFIX + "scheduling_latency_milliseconds",
            Histogram.builder(PREFIX + "scheduling_latency_milliseconds")
                .help("Latency from task submission to execution start")
                .buckets(1, 5, 10, 50, 100, 500, 1000, 5000)
                .label("scheduler", schedulerName)
                .build()
        );

        this.executionDuration = registry.register(
            PREFIX + "execution_duration_milliseconds",
            Histogram.builder(PREFIX + "execution_duration_milliseconds")
                .help("Duration of task execution")
                .buckets(1, 5, 10, 50, 100, 500, 1000, 5000, 10000, 30000)
                .label("scheduler", schedulerName)
                .build()
        );

        this.waitDuration = registry.register(
            PREFIX + "wait_duration_milliseconds",
            Histogram.builder(PREFIX + "wait_duration_milliseconds")
                .help("Duration tasks spend waiting in queue")
                .buckets(1, 5, 10, 50, 100, 500, 1000, 5000)
                .label("scheduler", schedulerName)
                .build()
        );

        logger.info("SchedulerMetrics initialized for scheduler: {}", schedulerName);
    }

    // ==================== Counter 操作 ====================

    /**
     * 记录任务提交
     */
    public void recordTaskSubmitted() {
        tasksSubmitted.inc();
        queuedCount.incrementAndGet();
    }

    /**
     * 记录任务开始执行
     */
    public void recordTaskStarted() {
        tasksExecuted.inc();
        queuedCount.decrementAndGet();
        runningCount.incrementAndGet();
    }

    /**
     * 记录任务成功
     */
    public void recordTaskSucceeded(long durationMs) {
        tasksSucceeded.inc();
        runningCount.decrementAndGet();
        executionDuration.observe(durationMs);
    }

    /**
     * 记录任务失败
     */
    public void recordTaskFailed(long durationMs) {
        tasksFailed.inc();
        runningCount.decrementAndGet();
        executionDuration.observe(durationMs);
    }

    /**
     * 记录任务取消
     */
    public void recordTaskCancelled() {
        tasksCancelled.inc();
        queuedCount.decrementAndGet();
    }

    /**
     * 记录任务超时
     */
    public void recordTaskTimedOut() {
        tasksTimedOut.inc();
        runningCount.decrementAndGet();
    }

    /**
     * 记录任务被拒绝
     */
    public void recordTaskRejected() {
        tasksRejected.inc();
    }

    /**
     * 记录触发器触发
     */
    public void recordTriggerFired() {
        triggersFired.inc();
    }

    /**
     * 记录调度器启动
     */
    public void recordSchedulerStart() {
        schedulerStarts.inc();
    }

    /**
     * 记录调度器停止
     */
    public void recordSchedulerStop() {
        schedulerStops.inc();
    }

    // ==================== Histogram 操作 ====================

    /**
     * 记录调度延迟
     */
    public void recordSchedulingLatency(long latencyMs) {
        schedulingLatency.observe(latencyMs);
    }

    /**
     * 记录等待时间
     */
    public void recordWaitDuration(long waitMs) {
        waitDuration.observe(waitMs);
    }

    /**
     * 开始计时执行时间
     */
    public Histogram.TimerContext startExecutionTimer() {
        return executionDuration.startTimer();
    }

    // ==================== Gauge 操作 ====================

    /**
     * 设置活跃线程数
     */
    public void setActiveThreads(int count) {
        activeThreads.set(count);
    }

    /**
     * 设置时间轮待执行任务数
     */
    public void setWheelPendingTasks(long count) {
        wheelPendingTasks.set(count);
    }

    /**
     * 设置存储任务数
     */
    public void setStoredJobs(long count) {
        storedJobs.set(count);
    }

    /**
     * 设置存储触发器数
     */
    public void setStoredTriggers(long count) {
        storedTriggers.set(count);
    }

    /**
     * 增加挂起任务数
     */
    public void incPausedTasks() {
        pausedCount.incrementAndGet();
    }

    /**
     * 减少挂起任务数
     */
    public void decPausedTasks() {
        pausedCount.decrementAndGet();
    }

    // ==================== 获取器 ====================

    public String getSchedulerName() {
        return schedulerName;
    }

    public MetricRegistry getRegistry() {
        return registry;
    }

    // ==================== 统计导出 ====================

    /**
     * 获取快速统计摘要
     */
    public QuickStats getQuickStats() {
        return new QuickStats(
            tasksSubmitted.getLongValue(),
            tasksExecuted.getLongValue(),
            tasksSucceeded.getLongValue(),
            tasksFailed.getLongValue(),
            runningCount.get(),
            queuedCount.get(),
            pausedCount.get()
        );
    }

    /**
     * 导出为Prometheus格式
     */
    public String toPrometheusFormat() {
        return registry.toPrometheusFormat();
    }

    /**
     * 快速统计摘要
     */
    public static class QuickStats {
        private final long submitted;
        private final long executed;
        private final long succeeded;
        private final long failed;
        private final long running;
        private final long queued;
        private final long paused;

        public QuickStats(long submitted, long executed, long succeeded, long failed,
                          long running, long queued, long paused) {
            this.submitted = submitted;
            this.executed = executed;
            this.succeeded = succeeded;
            this.failed = failed;
            this.running = running;
            this.queued = queued;
            this.paused = paused;
        }

        public long getSubmitted() { return submitted; }
        public long getExecuted() { return executed; }
        public long getSucceeded() { return succeeded; }
        public long getFailed() { return failed; }
        public long getRunning() { return running; }
        public long getQueued() { return queued; }
        public long getPaused() { return paused; }

        public double getSuccessRate() {
            if (executed == 0) return 100.0;
            return (double) succeeded / executed * 100.0;
        }

        @Override
        public String toString() {
            return String.format(
                "QuickStats{submitted=%d, executed=%d, succeeded=%d, failed=%d, " +
                "running=%d, queued=%d, paused=%d, successRate=%.2f%%}",
                submitted, executed, succeeded, failed,
                running, queued, paused, getSuccessRate()
            );
        }
    }
}
