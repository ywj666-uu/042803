package com.scheduler.fault;

import com.scheduler.core.*;
import com.scheduler.monitor.TaskMonitor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 容错管理器
 * 提供任务超时检测、重试策略和告警机制
 */
public class FaultToleranceManager {
    private static final Logger logger = LoggerFactory.getLogger(FaultToleranceManager.class);

    /**
     * 默认超时时间（毫秒）
     */
    private static final long DEFAULT_TIMEOUT = 30000;

    /**
     * 默认最大重试次数
     */
    private static final int DEFAULT_MAX_RETRY = 3;

    /**
     * 默认重试间隔（毫秒）
     */
    private static final long DEFAULT_RETRY_INTERVAL = 1000;

    /**
     * 超时执行器服务
     */
    private final ScheduledExecutorService timeoutExecutor;

    /**
     * 任务监控器
     */
    private final TaskMonitor taskMonitor;

    /**
     * 正在运行的任务映射（用于超时检测）
     */
    private final ConcurrentMap<String, RunningTaskInfo> runningTasks;

    /**
     * 告警处理器列表
     */
    private final List<TaskMonitor.AlertHandler> alertHandlers;

    /**
     * 构造函数
     */
    public FaultToleranceManager() {
        this(null);
    }

    /**
     * 构造函数
     *
     * @param taskMonitor 任务监控器
     */
    public FaultToleranceManager(TaskMonitor taskMonitor) {
        this.taskMonitor = taskMonitor;
        this.timeoutExecutor = Executors.newScheduledThreadPool(2);
        this.runningTasks = new ConcurrentHashMap<>();
        this.alertHandlers = new ArrayList<>();
    }

    /**
     * 启动容错管理器
     */
    public void start() {
        logger.info("Starting fault tolerance manager");
        
        // 启动超时检测任务
        timeoutExecutor.scheduleAtFixedRate(
                this::checkTimeouts,
                1,
                1,
                TimeUnit.SECONDS
        );
        
        logger.info("Fault tolerance manager started");
    }

    /**
     * 停止容错管理器
     */
    public void stop() {
        logger.info("Stopping fault tolerance manager");
        
        if (timeoutExecutor != null && !timeoutExecutor.isShutdown()) {
            timeoutExecutor.shutdown();
            try {
                if (!timeoutExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                    timeoutExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                timeoutExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        
        logger.info("Fault tolerance manager stopped");
    }

    /**
     * 提交任务执行（带超时检测）
     *
     * @param task        任务
     * @param executor    执行器服务
     * @param <V>         任务结果类型
     * @return 任务执行的Future
     */
    public <V> Future<V> submitWithTimeout(Task<V> task, ExecutorService executor) {
        if (task == null || executor == null) {
            throw new IllegalArgumentException("Task and executor cannot be null");
        }

        String taskId = task.getTaskId();
        TaskConfig config = task.getTaskConfig();
        
        // 获取超时时间
        long timeout = config.getTimeout();
        if (timeout <= 0) {
            timeout = DEFAULT_TIMEOUT;
        }

        // 创建任务包装器
        Callable<V> taskWrapper = createTaskWrapper(task);
        
        // 提交任务
        Future<V> future = executor.submit(taskWrapper);
        
        // 记录运行中任务信息
        RunningTaskInfo taskInfo = new RunningTaskInfo(
                taskId,
                task.getTaskName(),
                future,
                System.currentTimeMillis(),
                timeout
        );
        runningTasks.put(taskId, taskInfo);
        
        logger.debug("Task {} submitted with timeout: {}ms", taskId, timeout);
        
        return future;
    }

    /**
     * 创建任务包装器
     */
    private <V> Callable<V> createTaskWrapper(Task<V> task) {
        return () -> {
            String taskId = task.getTaskId();
            long startTime = System.currentTimeMillis();
            
            try {
                // 执行任务
                V result = task.call();
                
                // 记录执行结果
                TaskResult<V> taskResult = TaskResult.success(
                        taskId,
                        result,
                        startTime,
                        System.currentTimeMillis(),
                        task.getContext().getRetryCount()
                );
                
                // 通知监控器
                if (taskMonitor != null) {
                    taskMonitor.recordTaskResult(task, taskResult);
                }
                
                // 从运行中移除
                runningTasks.remove(taskId);
                
                return result;
                
            } catch (Exception e) {
                // 检查是否需要重试
                TaskContext context = task.getContext();
                TaskConfig config = task.getTaskConfig();
                
                int maxRetry = config.getMaxRetryCount();
                int currentRetry = context.getRetryCount();
                
                if (currentRetry < maxRetry) {
                    // 可以重试
                    context.incrementRetryCount();
                    logger.info("Task {} failed, will retry (attempt {}/{})", 
                            taskId, currentRetry + 1, maxRetry);
                    
                    // 从运行中移除，让调度器重新调度
                    runningTasks.remove(taskId);
                    
                    // 抛出异常，让调用者处理重试
                    throw e;
                }
                
                // 重试次数已用完，记录失败
                TaskResult<V> taskResult = TaskResult.failure(
                        taskId,
                        e,
                        startTime,
                        System.currentTimeMillis(),
                        currentRetry
                );
                
                // 通知监控器
                if (taskMonitor != null) {
                    taskMonitor.recordTaskResult(task, taskResult);
                }
                
                // 触发告警
                if (config.isAlertOnFailure()) {
                    triggerAlert(task, taskResult);
                }
                
                // 从运行中移除
                runningTasks.remove(taskId);
                
                throw e;
            }
        };
    }

    /**
     * 检查超时任务
     */
    private void checkTimeouts() {
        try {
            long now = System.currentTimeMillis();
            
            for (Map.Entry<String, RunningTaskInfo> entry : runningTasks.entrySet()) {
                String taskId = entry.getKey();
                RunningTaskInfo taskInfo = entry.getValue();
                
                long elapsed = now - taskInfo.startTime;
                if (elapsed > taskInfo.timeout) {
                    // 任务超时
                    logger.warn("Task {} timeout detected, elapsed: {}ms, timeout: {}ms", 
                            taskId, elapsed, taskInfo.timeout);
                    
                    // 取消任务
                    boolean cancelled = taskInfo.future.cancel(true);
                    
                    // 创建超时结果
                    TaskResult<?> timeoutResult = TaskResult.timeout(
                            taskId,
                            taskInfo.startTime,
                            now,
                            0
                    );
                    
                    // 触发告警
                    triggerAlert(taskInfo.taskName, taskId, timeoutResult);
                    
                    // 从运行中移除
                    runningTasks.remove(taskId);
                    
                    logger.info("Task {} timeout handled, cancelled: {}", taskId, cancelled);
                }
            }
        } catch (Exception e) {
            logger.error("Error checking task timeouts", e);
        }
    }

    /**
     * 触发告警
     */
    private void triggerAlert(Task<?> task, TaskResult<?> result) {
        triggerAlert(task.getTaskName(), task.getTaskId(), result);
    }

    /**
     * 触发告警
     */
    private void triggerAlert(String taskName, String taskId, TaskResult<?> result) {
        // 创建告警信息
        TaskMonitor.AlertInfo alertInfo = new TaskMonitor.AlertInfo(
                taskId,
                taskName,
                result.getStatus(),
                result.getException(),
                result.getExecutionTime(),
                result.getRetryCount(),
                new Date()
        );
        
        // 通知告警处理器
        for (TaskMonitor.AlertHandler handler : alertHandlers) {
            try {
                handler.handle(alertInfo);
            } catch (Exception e) {
                logger.error("Error handling alert", e);
            }
        }
        
        // 默认日志告警
        logger.error("ALERT: Task {} ({}) failed. Status: {}, Exception: {}",
                taskName, taskId,
                result.getStatus(),
                result.getException() != null ? result.getException().getMessage() : "Unknown");
    }

    /**
     * 取消任务
     *
     * @param taskId              任务ID
     * @param mayInterruptIfRunning 是否允许中断
     * @return 是否成功取消
     */
    public boolean cancelTask(String taskId, boolean mayInterruptIfRunning) {
        RunningTaskInfo taskInfo = runningTasks.remove(taskId);
        if (taskInfo != null) {
            return taskInfo.future.cancel(mayInterruptIfRunning);
        }
        return false;
    }

    /**
     * 检查任务是否正在运行
     *
     * @param taskId 任务ID
     * @return 是否正在运行
     */
    public boolean isTaskRunning(String taskId) {
        return runningTasks.containsKey(taskId);
    }

    /**
     * 获取运行中任务的数量
     *
     * @return 运行中任务数量
     */
    public int getRunningTaskCount() {
        return runningTasks.size();
    }

    /**
     * 获取所有运行中任务的ID
     *
     * @return 运行中任务ID集合
     */
    public Set<String> getRunningTaskIds() {
        return new HashSet<>(runningTasks.keySet());
    }

    /**
     * 添加告警处理器
     *
     * @param handler 告警处理器
     */
    public void addAlertHandler(TaskMonitor.AlertHandler handler) {
        if (handler != null) {
            alertHandlers.add(handler);
        }
    }

    /**
     * 移除告警处理器
     *
     * @param handler 告警处理器
     */
    public void removeAlertHandler(TaskMonitor.AlertHandler handler) {
        alertHandlers.remove(handler);
    }

    /**
     * 获取任务监控器
     *
     * @return 任务监控器
     */
    public TaskMonitor getTaskMonitor() {
        return taskMonitor;
    }

    /**
     * 运行中任务信息
     */
    private static class RunningTaskInfo {
        final String taskId;
        final String taskName;
        final Future<?> future;
        final long startTime;
        final long timeout;

        public RunningTaskInfo(String taskId, String taskName, Future<?> future, 
                                long startTime, long timeout) {
            this.taskId = taskId;
            this.taskName = taskName;
            this.future = future;
            this.startTime = startTime;
            this.timeout = timeout;
        }
    }
}
