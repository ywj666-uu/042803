package com.scheduler.monitor;

import com.scheduler.core.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 任务监控器
 * 负责监控任务执行状态、收集统计信息、记录日志
 */
public class TaskMonitor implements TaskStateManager.TaskStatusListener {
    private static final Logger logger = LoggerFactory.getLogger(TaskMonitor.class);

    /**
     * 监控器名称
     */
    private final String name;

    /**
     * 任务状态管理器
     */
    private final TaskStateManager stateManager;

    /**
     * 任务执行计数器
     */
    private final ConcurrentMap<String, AtomicLong> taskExecutionCounts;

    /**
     * 任务执行成功计数器
     */
    private final ConcurrentMap<String, AtomicLong> taskSuccessCounts;

    /**
     * 任务执行失败计数器
     */
    private final ConcurrentMap<String, AtomicLong> taskFailureCounts;

    /**
     * 任务执行时间累计
     */
    private final ConcurrentMap<String, AtomicLong> taskExecutionTimeTotal;

    /**
     * 任务执行最大时间
     */
    private final ConcurrentMap<String, AtomicLong> taskExecutionTimeMax;

    /**
     * 任务执行最小时间
     */
    private final ConcurrentMap<String, AtomicLong> taskExecutionTimeMin;

    /**
     * 统计信息打印调度器
     */
    private ScheduledExecutorService statsScheduler;

    /**
     * 统计信息打印间隔（秒）
     */
    private long statsPrintInterval = 60;

    /**
     * 是否启用详细日志
     */
    private boolean verboseLogging = false;

    /**
     * 告警处理器列表
     */
    private final List<AlertHandler> alertHandlers;

    /**
     * 构造函数
     */
    public TaskMonitor() {
        this("TaskMonitor");
    }

    /**
     * 构造函数
     *
     * @param name 监控器名称
     */
    public TaskMonitor(String name) {
        this.name = name;
        this.stateManager = new TaskStateManager();
        this.taskExecutionCounts = new ConcurrentHashMap<>();
        this.taskSuccessCounts = new ConcurrentHashMap<>();
        this.taskFailureCounts = new ConcurrentHashMap<>();
        this.taskExecutionTimeTotal = new ConcurrentHashMap<>();
        this.taskExecutionTimeMax = new ConcurrentHashMap<>();
        this.taskExecutionTimeMin = new ConcurrentHashMap<>();
        this.alertHandlers = new ArrayList<>();

        // 注册状态监听器
        this.stateManager.addStatusListener(this);
    }

    /**
     * 启动监控器
     */
    public void start() {
        logger.info("Starting task monitor: {}", name);
        
        // 启动统计信息打印调度器
        if (statsPrintInterval > 0) {
            statsScheduler = Executors.newSingleThreadScheduledExecutor();
            statsScheduler.scheduleAtFixedRate(
                this::printStatistics,
                statsPrintInterval,
                statsPrintInterval,
                TimeUnit.SECONDS
            );
            logger.info("Statistics print scheduled every {} seconds", statsPrintInterval);
        }
    }

    /**
     * 停止监控器
     */
    public void stop() {
        logger.info("Stopping task monitor: {}", name);
        
        if (statsScheduler != null && !statsScheduler.isShutdown()) {
            statsScheduler.shutdown();
            try {
                if (!statsScheduler.awaitTermination(30, TimeUnit.SECONDS)) {
                    statsScheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                statsScheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        
        logger.info("Task monitor {} stopped", name);
    }

    /**
     * 记录任务开始执行
     *
     * @param task 任务
     */
    public void recordTaskStart(Task<?> task) {
        if (task == null) return;
        
        String taskId = task.getTaskId();
        
        // 增加执行计数
        AtomicLong count = taskExecutionCounts.computeIfAbsent(
                taskId,
                k -> new AtomicLong(0)
        );
        count.incrementAndGet();
        
        if (verboseLogging) {
            logger.debug("Task {} started execution (count: {})", 
                    taskId, count.get());
        }
    }

    /**
     * 记录任务执行结果
     *
     * @param task   任务
     * @param result 执行结果
     */
    public void recordTaskResult(Task<?> task, TaskResult<?> result) {
        if (task == null || result == null) return;
        
        String taskId = task.getTaskId();
        
        // 记录到状态管理器
        stateManager.recordExecutionResult(task, result);
        
        // 更新统计信息
        if (result.isSuccess()) {
            // 成功计数
            AtomicLong successCount = taskSuccessCounts.computeIfAbsent(
                    taskId,
                    k -> new AtomicLong(0)
            );
            successCount.incrementAndGet();
        } else {
            // 失败计数
            AtomicLong failureCount = taskFailureCounts.computeIfAbsent(
                    taskId,
                    k -> new AtomicLong(0)
            );
            failureCount.incrementAndGet();
            
            // 触发告警
            if (task.getTaskConfig().isAlertOnFailure()) {
                triggerAlert(task, result);
            }
        }
        
        // 更新执行时间统计
        long executionTime = result.getExecutionTime();
        AtomicLong totalTime = taskExecutionTimeTotal.computeIfAbsent(
                taskId,
                k -> new AtomicLong(0)
        );
        totalTime.addAndGet(executionTime);
        
        // 更新最大执行时间
        AtomicLong maxTime = taskExecutionTimeMax.computeIfAbsent(
                taskId,
                k -> new AtomicLong(0)
        );
        long currentMax = maxTime.get();
        while (executionTime > currentMax && !maxTime.compareAndSet(currentMax, executionTime)) {
            currentMax = maxTime.get();
        }
        
        // 更新最小执行时间
        AtomicLong minTime = taskExecutionTimeMin.computeIfAbsent(
                taskId,
                k -> new AtomicLong(Long.MAX_VALUE)
        );
        long currentMin = minTime.get();
        while (executionTime < currentMin && !minTime.compareAndSet(currentMin, executionTime)) {
            currentMin = minTime.get();
        }
        
        if (verboseLogging) {
            logger.info("Task {} execution recorded: status={}, time={}ms", 
                    taskId, result.getStatus(), executionTime);
        }
    }

    /**
     * 触发告警
     *
     * @param task   任务
     * @param result 执行结果
     */
    private void triggerAlert(Task<?> task, TaskResult<?> result) {
        if (alertHandlers.isEmpty()) {
            // 默认日志告警
            logger.error("ALERT: Task {} ({}) failed. Status: {}, Exception: {}",
                    task.getTaskName(), task.getTaskId(),
                    result.getStatus(), 
                    result.getException() != null ? result.getException().getMessage() : "Unknown");
            return;
        }
        
        // 创建告警信息
        AlertInfo alertInfo = new AlertInfo(
                task.getTaskId(),
                task.getTaskName(),
                result.getStatus(),
                result.getException(),
                result.getExecutionTime(),
                result.getRetryCount(),
                new Date()
        );
        
        // 通知所有告警处理器
        for (AlertHandler handler : alertHandlers) {
            try {
                handler.handle(alertInfo);
            } catch (Exception e) {
                logger.error("Error handling alert", e);
            }
        }
    }

    /**
     * 获取任务执行次数
     *
     * @param taskId 任务ID
     * @return 执行次数
     */
    public long getExecutionCount(String taskId) {
        AtomicLong count = taskExecutionCounts.get(taskId);
        return count != null ? count.get() : 0;
    }

    /**
     * 获取任务成功次数
     *
     * @param taskId 任务ID
     * @return 成功次数
     */
    public long getSuccessCount(String taskId) {
        AtomicLong count = taskSuccessCounts.get(taskId);
        return count != null ? count.get() : 0;
    }

    /**
     * 获取任务失败次数
     *
     * @param taskId 任务ID
     * @return 失败次数
     */
    public long getFailureCount(String taskId) {
        AtomicLong count = taskFailureCounts.get(taskId);
        return count != null ? count.get() : 0;
    }

    /**
     * 获取任务平均执行时间
     *
     * @param taskId 任务ID
     * @return 平均执行时间（毫秒）
     */
    public double getAverageExecutionTime(String taskId) {
        AtomicLong totalTime = taskExecutionTimeTotal.get(taskId);
        AtomicLong count = taskExecutionCounts.get(taskId);
        
        if (totalTime == null || count == null || count.get() == 0) {
            return 0;
        }
        
        return (double) totalTime.get() / count.get();
    }

    /**
     * 获取任务最大执行时间
     *
     * @param taskId 任务ID
     * @return 最大执行时间（毫秒）
     */
    public long getMaxExecutionTime(String taskId) {
        AtomicLong maxTime = taskExecutionTimeMax.get(taskId);
        return maxTime != null ? maxTime.get() : 0;
    }

    /**
     * 获取任务最小执行时间
     *
     * @param taskId 任务ID
     * @return 最小执行时间（毫秒）
     */
    public long getMinExecutionTime(String taskId) {
        AtomicLong minTime = taskExecutionTimeMin.get(taskId);
        return minTime != null && minTime.get() != Long.MAX_VALUE ? minTime.get() : 0;
    }

    /**
     * 获取任务执行历史
     *
     * @param taskId 任务ID
     * @return 执行历史列表
     */
    public List<TaskExecutionHistory> getTaskHistory(String taskId) {
        return stateManager.getTaskHistory(taskId);
    }

    /**
     * 获取统计信息
     *
     * @return 统计信息
     */
    public TaskStateManager.TaskStatistics getStatistics() {
        return stateManager.getStatistics();
    }

    /**
     * 打印统计信息
     */
    public void printStatistics() {
        TaskStateManager.TaskStatistics stats = getStatistics();
        
        logger.info("=== Task Monitor Statistics ===");
        logger.info("Total tasks: {}", stats.getTotalTasks());
        logger.info("Running: {}", stats.getRunning());
        logger.info("Success: {}", stats.getSuccess());
        logger.info("Failed: {}", stats.getFailed());
        logger.info("Pending: {}", stats.getPending());
        logger.info("Cancelled: {}", stats.getCancelled());
        logger.info("==============================");
        
        // 打印每个任务的详细统计
        Set<String> taskIds = new HashSet<>();
        taskIds.addAll(taskExecutionCounts.keySet());
        
        if (!taskIds.isEmpty()) {
            logger.info("=== Individual Task Statistics ===");
            for (String taskId : taskIds) {
                long execCount = getExecutionCount(taskId);
                long successCount = getSuccessCount(taskId);
                long failureCount = getFailureCount(taskId);
                double avgTime = getAverageExecutionTime(taskId);
                long maxTime = getMaxExecutionTime(taskId);
                long minTime = getMinExecutionTime(taskId);
                
                logger.info("Task {}: executions={}, success={}, failure={}, " +
                        "avgTime={}ms, maxTime={}ms, minTime={}ms",
                        taskId, execCount, successCount, failureCount,
                        String.format("%.2f", avgTime), maxTime, minTime);
            }
            logger.info("==================================");
        }
    }

    /**
     * 添加告警处理器
     *
     * @param handler 告警处理器
     */
    public void addAlertHandler(AlertHandler handler) {
        if (handler != null) {
            alertHandlers.add(handler);
        }
    }

    /**
     * 移除告警处理器
     *
     * @param handler 告警处理器
     */
    public void removeAlertHandler(AlertHandler handler) {
        alertHandlers.remove(handler);
    }

    @Override
    public void onStatusChange(Task<?> task, TaskStatus newStatus, TaskStatus oldStatus) {
        if (verboseLogging) {
            logger.debug("Task {} status changed: {} -> {}", 
                    task.getTaskId(), oldStatus, newStatus);
        }
        
        // 记录任务开始
        if (newStatus == TaskStatus.RUNNING) {
            recordTaskStart(task);
        }
    }

    @Override
    public void onExecutionComplete(Task<?> task, TaskResult<?> result) {
        // 已经在 recordTaskResult 中处理
    }

    public String getName() {
        return name;
    }

    public TaskStateManager getStateManager() {
        return stateManager;
    }

    public long getStatsPrintInterval() {
        return statsPrintInterval;
    }

    public void setStatsPrintInterval(long statsPrintInterval) {
        this.statsPrintInterval = statsPrintInterval;
    }

    public boolean isVerboseLogging() {
        return verboseLogging;
    }

    public void setVerboseLogging(boolean verboseLogging) {
        this.verboseLogging = verboseLogging;
    }

    /**
     * 告警信息
     */
    public static class AlertInfo {
        private final String taskId;
        private final String taskName;
        private final TaskStatus status;
        private final Throwable exception;
        private final long executionTime;
        private final int retryCount;
        private final Date timestamp;

        public AlertInfo(String taskId, String taskName, TaskStatus status,
                          Throwable exception, long executionTime, 
                          int retryCount, Date timestamp) {
            this.taskId = taskId;
            this.taskName = taskName;
            this.status = status;
            this.exception = exception;
            this.executionTime = executionTime;
            this.retryCount = retryCount;
            this.timestamp = timestamp;
        }

        public String getTaskId() {
            return taskId;
        }

        public String getTaskName() {
            return taskName;
        }

        public TaskStatus getStatus() {
            return status;
        }

        public Throwable getException() {
            return exception;
        }

        public long getExecutionTime() {
            return executionTime;
        }

        public int getRetryCount() {
            return retryCount;
        }

        public Date getTimestamp() {
            return timestamp;
        }

        @Override
        public String toString() {
            return "AlertInfo{" +
                    "taskId='" + taskId + '\'' +
                    ", taskName='" + taskName + '\'' +
                    ", status=" + status +
                    ", exception=" + (exception != null ? exception.getMessage() : "null") +
                    ", executionTime=" + executionTime +
                    ", retryCount=" + retryCount +
                    ", timestamp=" + timestamp +
                    '}';
        }
    }

    /**
     * 告警处理器接口
     */
    public interface AlertHandler {
        /**
         * 处理告警
         *
         * @param alertInfo 告警信息
         */
        void handle(AlertInfo alertInfo);
    }
}
