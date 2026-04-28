package com.scheduler;

import com.scheduler.core.*;
import com.scheduler.fault.FaultToleranceManager;
import com.scheduler.monitor.TaskMonitor;
import com.scheduler.monitor.TaskStateManager;
import com.scheduler.scheduler.TaskScheduler;
import com.scheduler.scheduler.TaskSchedulerImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * 任务调度器客户端
 * 统一的任务调度入口，整合所有组件
 */
public class TaskSchedulerClient {
    private static final Logger logger = LoggerFactory.getLogger(TaskSchedulerClient.class);

    /**
     * 默认实例
     */
    private static TaskSchedulerClient instance;

    /**
     * 任务调度器
     */
    private final TaskScheduler scheduler;

    /**
     * 任务监控器
     */
    private final TaskMonitor monitor;

    /**
     * 容错管理器
     */
    private final FaultToleranceManager faultManager;

    /**
     * 是否已经启动
     */
    private volatile boolean started = false;

    /**
     * 是否已经关闭
     */
    private volatile boolean shutdown = false;

    /**
     * 获取默认实例
     *
     * @return 默认实例
     */
    public static synchronized TaskSchedulerClient getInstance() {
        if (instance == null) {
            instance = new TaskSchedulerClient();
        }
        return instance;
    }

    /**
     * 构造函数
     */
    public TaskSchedulerClient() {
        this("TaskSchedulerClient", 5, 20);
    }

    /**
     * 构造函数
     *
     * @param name         调度器名称
     * @param corePoolSize 核心线程池大小
     * @param maxPoolSize  最大线程池大小
     */
    public TaskSchedulerClient(String name, int corePoolSize, int maxPoolSize) {
        this.monitor = new TaskMonitor(name + "-Monitor");
        this.faultManager = new FaultToleranceManager(monitor);
        this.scheduler = new TaskSchedulerImpl(name, corePoolSize, maxPoolSize);
    }

    /**
     * 启动调度器
     */
    public synchronized void start() {
        if (started) {
            logger.warn("Task scheduler client is already started");
            return;
        }
        if (shutdown) {
            throw new IllegalStateException("Cannot start a shutdown scheduler");
        }

        logger.info("Starting task scheduler client");

        // 启动监控器
        monitor.start();

        // 启动容错管理器
        faultManager.start();

        // 启动调度器
        scheduler.start();

        started = true;
        logger.info("Task scheduler client started successfully");
    }

    /**
     * 关闭调度器
     */
    public synchronized void shutdown() {
        if (shutdown) {
            logger.warn("Task scheduler client is already shutdown");
            return;
        }
        if (!started) {
            shutdown = true;
            return;
        }

        logger.info("Shutting down task scheduler client");

        // 关闭调度器
        scheduler.shutdown();

        // 关闭容错管理器
        faultManager.stop();

        // 关闭监控器
        monitor.stop();

        started = false;
        shutdown = true;
        logger.info("Task scheduler client shutdown complete");
    }

    /**
     * 立即关闭调度器
     */
    public synchronized void shutdownNow() {
        logger.info("Force shutting down task scheduler client");

        scheduler.shutdownNow();
        faultManager.stop();
        monitor.stop();

        started = false;
        shutdown = true;
        logger.info("Task scheduler client force shutdown complete");
    }

    /**
     * 提交任务并立即执行
     *
     * @param task 要执行的任务
     * @param <V>  任务结果类型
     * @return 任务执行的Future对象
     */
    public <V> ScheduledFuture<V> submit(Task<V> task) {
        checkStarted();
        return scheduler.submit(task);
    }

    /**
     * 提交延迟任务
     *
     * @param task  要执行的任务
     * @param delay 延迟时间
     * @param unit  时间单位
     * @param <V>   任务结果类型
     * @return 任务执行的Future对象
     */
    public <V> ScheduledFuture<V> schedule(Task<V> task, long delay, TimeUnit unit) {
        checkStarted();
        return scheduler.schedule(task, delay, unit);
    }

    /**
     * 提交固定延迟任务
     *
     * @param task         要执行的任务
     * @param initialDelay 初始延迟
     * @param delay        固定延迟
     * @param unit         时间单位
     * @param <V>          任务结果类型
     * @return 任务执行的Future对象
     */
    public <V> ScheduledFuture<V> scheduleWithFixedDelay(Task<V> task, 
                                                            long initialDelay, long delay, 
                                                            TimeUnit unit) {
        checkStarted();
        return scheduler.scheduleWithFixedDelay(task, initialDelay, delay, unit);
    }

    /**
     * 提交固定频率任务
     *
     * @param task         要执行的任务
     * @param initialDelay 初始延迟
     * @param period       执行周期
     * @param unit         时间单位
     * @param <V>          任务结果类型
     * @return 任务执行的Future对象
     */
    public <V> ScheduledFuture<V> scheduleAtFixedRate(Task<V> task, 
                                                         long initialDelay, long period, 
                                                         TimeUnit unit) {
        checkStarted();
        return scheduler.scheduleAtFixedRate(task, initialDelay, period, unit);
    }

    /**
     * 使用Cron表达式调度任务
     *
     * @param task           要执行的任务
     * @param cronExpression Cron表达式
     * @param <V>            任务结果类型
     * @return 任务执行的Future对象
     */
    public <V> ScheduledFuture<V> scheduleWithCron(Task<V> task, String cronExpression) {
        checkStarted();
        return scheduler.scheduleWithCron(task, cronExpression);
    }

    /**
     * 根据任务配置调度任务
     *
     * @param task 要执行的任务（包含配置）
     * @param <V>  任务结果类型
     * @return 任务执行的Future对象
     */
    public <V> ScheduledFuture<V> schedule(Task<V> task) {
        checkStarted();
        return scheduler.schedule(task);
    }

    /**
     * 取消任务
     *
     * @param taskId                任务ID
     * @param mayInterruptIfRunning 是否中断正在运行的任务
     * @return 是否取消成功
     */
    public boolean cancel(String taskId, boolean mayInterruptIfRunning) {
        return scheduler.cancel(taskId, mayInterruptIfRunning);
    }

    /**
     * 暂停任务
     *
     * @param taskId 任务ID
     * @return 是否暂停成功
     */
    public boolean pause(String taskId) {
        return scheduler.pause(taskId);
    }

    /**
     * 恢复任务
     *
     * @param taskId 任务ID
     * @return 是否恢复成功
     */
    public boolean resume(String taskId) {
        return scheduler.resume(taskId);
    }

    /**
     * 获取任务状态
     *
     * @param taskId 任务ID
     * @return 任务状态
     */
    public TaskStatus getTaskStatus(String taskId) {
        return scheduler.getTaskStatus(taskId);
    }

    /**
     * 获取所有已调度的任务ID
     *
     * @return 任务ID集合
     */
    public Collection<String> getScheduledTaskIds() {
        return scheduler.getScheduledTaskIds();
    }

    /**
     * 检查任务是否存在
     *
     * @param taskId 任务ID
     * @return 是否存在
     */
    public boolean exists(String taskId) {
        return scheduler.exists(taskId);
    }

    /**
     * 获取任务执行历史
     *
     * @param taskId 任务ID
     * @return 执行历史列表
     */
    public List<?> getTaskHistory(String taskId) {
        return monitor.getTaskHistory(taskId);
    }

    /**
     * 获取任务执行统计
     *
     * @param taskId 任务ID
     * @return 统计信息
     */
    public TaskStatistics getTaskStatistics(String taskId) {
        return new TaskStatistics(
                monitor.getExecutionCount(taskId),
                monitor.getSuccessCount(taskId),
                monitor.getFailureCount(taskId),
                monitor.getAverageExecutionTime(taskId),
                monitor.getMaxExecutionTime(taskId),
                monitor.getMinExecutionTime(taskId)
        );
    }

    /**
     * 获取整体统计信息
     *
     * @return 整体统计信息
     */
    public TaskStateManager.TaskStatistics getOverallStatistics() {
        return monitor.getStatistics();
    }

    /**
     * 打印统计信息
     */
    public void printStatistics() {
        monitor.printStatistics();
    }

    /**
     * 添加告警处理器
     *
     * @param handler 告警处理器
     */
    public void addAlertHandler(TaskMonitor.AlertHandler handler) {
        monitor.addAlertHandler(handler);
        faultManager.addAlertHandler(handler);
    }

    /**
     * 检查调度器是否已启动
     */
    private void checkStarted() {
        if (!started) {
            throw new IllegalStateException("Task scheduler client is not started");
        }
        if (shutdown) {
            throw new IllegalStateException("Task scheduler client is shutdown");
        }
    }

    /**
     * 检查是否已启动
     *
     * @return 是否已启动
     */
    public boolean isStarted() {
        return started;
    }

    /**
     * 检查是否已关闭
     *
     * @return 是否已关闭
     */
    public boolean isShutdown() {
        return shutdown;
    }

    /**
     * 获取任务调度器
     *
     * @return 任务调度器
     */
    public TaskScheduler getScheduler() {
        return scheduler;
    }

    /**
     * 获取任务监控器
     *
     * @return 任务监控器
     */
    public TaskMonitor getMonitor() {
        return monitor;
    }

    /**
     * 获取容错管理器
     *
     * @return 容错管理器
     */
    public FaultToleranceManager getFaultManager() {
        return faultManager;
    }

    /**
     * 任务统计信息
     */
    public static class TaskStatistics {
        private final long executionCount;
        private final long successCount;
        private final long failureCount;
        private final double averageExecutionTime;
        private final long maxExecutionTime;
        private final long minExecutionTime;

        public TaskStatistics(long executionCount, long successCount, long failureCount,
                               double averageExecutionTime, long maxExecutionTime, 
                               long minExecutionTime) {
            this.executionCount = executionCount;
            this.successCount = successCount;
            this.failureCount = failureCount;
            this.averageExecutionTime = averageExecutionTime;
            this.maxExecutionTime = maxExecutionTime;
            this.minExecutionTime = minExecutionTime;
        }

        public long getExecutionCount() {
            return executionCount;
        }

        public long getSuccessCount() {
            return successCount;
        }

        public long getFailureCount() {
            return failureCount;
        }

        public double getAverageExecutionTime() {
            return averageExecutionTime;
        }

        public long getMaxExecutionTime() {
            return maxExecutionTime;
        }

        public long getMinExecutionTime() {
            return minExecutionTime;
        }

        @Override
        public String toString() {
            return "TaskStatistics{" +
                    "executionCount=" + executionCount +
                    ", successCount=" + successCount +
                    ", failureCount=" + failureCount +
                    ", averageExecutionTime=" + String.format("%.2f", averageExecutionTime) + "ms" +
                    ", maxExecutionTime=" + maxExecutionTime + "ms" +
                    ", minExecutionTime=" + minExecutionTime + "ms" +
                    '}';
        }
    }
}
