package com.scheduler.scheduler;

import com.scheduler.core.*;
import com.scheduler.cron.CronExpression;
import com.scheduler.queue.DelayedTaskQueue;
import com.scheduler.queue.PriorityTaskQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.ParseException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 任务调度器实现
 * 支持多种调度方式：立即执行、延迟执行、固定延迟、固定频率、Cron表达式
 */
public class TaskSchedulerImpl implements TaskScheduler {
    private static final Logger logger = LoggerFactory.getLogger(TaskSchedulerImpl.class);

    /**
     * 默认线程池大小
     */
    private static final int DEFAULT_CORE_POOL_SIZE = 5;

    /**
     * 默认最大线程池大小
     */
    private static final int DEFAULT_MAX_POOL_SIZE = 20;

    /**
     * 调度器名称
     */
    private final String name;

    /**
     * 核心线程池大小
     */
    private final int corePoolSize;

    /**
     * 最大线程池大小
     */
    private final int maxPoolSize;

    /**
     * 调度器启动状态
     */
    private final AtomicBoolean started = new AtomicBoolean(false);

    /**
     * 调度器关闭状态
     */
    private final AtomicBoolean shutdown = new AtomicBoolean(false);

    /**
     * 任务执行器（用于执行具体任务）
     */
    private ScheduledExecutorService executorService;

    /**
     * 延迟任务队列（用于定时任务调度）
     */
    private final DelayedTaskQueue delayedTaskQueue;

    /**
     * 优先级任务队列（用于立即执行的任务）
     */
    private final PriorityTaskQueue priorityTaskQueue;

    /**
     * 任务信息映射表
     */
    private final ConcurrentMap<String, TaskInfo> taskInfoMap;

    /**
     * Cron调度线程
     */
    private ScheduledFuture<?> cronSchedulerFuture;

    /**
     * 任务分发线程
     */
    private Future<?> taskDispatcherFuture;

    /**
     * 构造函数
     */
    public TaskSchedulerImpl() {
        this("TaskScheduler", DEFAULT_CORE_POOL_SIZE, DEFAULT_MAX_POOL_SIZE);
    }

    /**
     * 构造函数
     *
     * @param name         调度器名称
     * @param corePoolSize 核心线程池大小
     * @param maxPoolSize  最大线程池大小
     */
    public TaskSchedulerImpl(String name, int corePoolSize, int maxPoolSize) {
        this.name = name;
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.delayedTaskQueue = new DelayedTaskQueue();
        this.priorityTaskQueue = new PriorityTaskQueue();
        this.taskInfoMap = new ConcurrentHashMap<>();
    }

    @Override
    public void start() {
        if (!started.compareAndSet(false, true)) {
            logger.warn("Scheduler {} is already started", name);
            return;
        }

        logger.info("Starting scheduler: {}", name);

        // 创建执行器服务
        this.executorService = new ScheduledThreadPoolExecutor(corePoolSize);

        // 启动Cron调度线程（每秒检查一次）
        cronSchedulerFuture = ((ScheduledExecutorService) executorService).scheduleAtFixedRate(
            this::processCronTasks,
            0,
            1,
            TimeUnit.SECONDS
        );

        // 启动任务分发线程
        taskDispatcherFuture = executorService.submit(this::dispatchTasks);

        logger.info("Scheduler {} started successfully", name);
    }

    @Override
    public void shutdown() {
        if (!shutdown.compareAndSet(false, true)) {
            logger.warn("Scheduler {} is already shutdown", name);
            return;
        }

        logger.info("Shutting down scheduler: {}", name);

        // 停止Cron调度线程
        if (cronSchedulerFuture != null) {
            cronSchedulerFuture.cancel(false);
        }

        // 停止任务分发线程
        if (taskDispatcherFuture != null) {
            taskDispatcherFuture.cancel(false);
        }

        // 关闭执行器
        if (executorService != null) {
            executorService.shutdown();
            try {
                if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
                    executorService.shutdownNow();
                }
            } catch (InterruptedException e) {
                executorService.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        started.set(false);
        logger.info("Scheduler {} shutdown complete", name);
    }

    @Override
    public void shutdownNow() {
        logger.info("Force shutting down scheduler: {}", name);

        if (cronSchedulerFuture != null) {
            cronSchedulerFuture.cancel(true);
        }
        if (taskDispatcherFuture != null) {
            taskDispatcherFuture.cancel(true);
        }
        if (executorService != null) {
            executorService.shutdownNow();
        }

        shutdown.set(true);
        started.set(false);
        logger.info("Scheduler {} force shutdown complete", name);
    }

    @Override
    public boolean isStarted() {
        return started.get() && !shutdown.get();
    }

    @Override
    public boolean isShutdown() {
        return shutdown.get();
    }

    @Override
    public <V> ScheduledFuture<V> submit(Task<V> task) {
        checkStarted();
        return schedule(task, 0, TimeUnit.MILLISECONDS);
    }

    @Override
    public <V> ScheduledFuture<V> schedule(Task<V> task, long delay, TimeUnit unit) {
        checkStarted();

        String taskId = task.getTaskId();
        if (taskInfoMap.containsKey(taskId)) {
            logger.warn("Task {} already exists in scheduler", taskId);
            return null;
        }

        // 设置任务状态为已调度
        task.setStatus(TaskStatus.SCHEDULED);

        // 创建任务信息
        TaskInfo taskInfo = new TaskInfo(task, ScheduleType.DELAYED);
        taskInfo.setDelay(delay);
        taskInfo.setTimeUnit(unit);

        // 计算执行时间
        long executeTime = System.currentTimeMillis() + unit.toMillis(delay);
        taskInfo.setNextExecuteTime(executeTime);

        // 添加到延迟队列
        delayedTaskQueue.offer(task, executeTime);
        taskInfoMap.put(taskId, taskInfo);

        logger.info("Task {} scheduled to execute in {} {}", taskId, delay, unit);

        return new TaskFutureWrapper<>(taskId, this);
    }

    @Override
    public <V> ScheduledFuture<V> scheduleWithFixedDelay(Task<V> task, long initialDelay, long delay, 
                                                            TimeUnit unit) {
        checkStarted();

        String taskId = task.getTaskId();
        if (taskInfoMap.containsKey(taskId)) {
            logger.warn("Task {} already exists in scheduler", taskId);
            return null;
        }

        task.setStatus(TaskStatus.SCHEDULED);

        TaskInfo taskInfo = new TaskInfo(task, ScheduleType.FIXED_DELAY);
        taskInfo.setInitialDelay(initialDelay);
        taskInfo.setDelay(delay);
        taskInfo.setTimeUnit(unit);

        long executeTime = System.currentTimeMillis() + unit.toMillis(initialDelay);
        taskInfo.setNextExecuteTime(executeTime);

        delayedTaskQueue.offer(task, executeTime);
        taskInfoMap.put(taskId, taskInfo);

        logger.info("Task {} scheduled with fixed delay: initialDelay={}ms, delay={}ms", 
                taskId, unit.toMillis(initialDelay), unit.toMillis(delay));

        return new TaskFutureWrapper<>(taskId, this);
    }

    @Override
    public <V> ScheduledFuture<V> scheduleAtFixedRate(Task<V> task, long initialDelay, long period, 
                                                         TimeUnit unit) {
        checkStarted();

        String taskId = task.getTaskId();
        if (taskInfoMap.containsKey(taskId)) {
            logger.warn("Task {} already exists in scheduler", taskId);
            return null;
        }

        task.setStatus(TaskStatus.SCHEDULED);

        TaskInfo taskInfo = new TaskInfo(task, ScheduleType.FIXED_RATE);
        taskInfo.setInitialDelay(initialDelay);
        taskInfo.setPeriod(period);
        taskInfo.setTimeUnit(unit);

        long executeTime = System.currentTimeMillis() + unit.toMillis(initialDelay);
        taskInfo.setNextExecuteTime(executeTime);

        delayedTaskQueue.offer(task, executeTime);
        taskInfoMap.put(taskId, taskInfo);

        logger.info("Task {} scheduled at fixed rate: initialDelay={}ms, period={}ms", 
                taskId, unit.toMillis(initialDelay), unit.toMillis(period));

        return new TaskFutureWrapper<>(taskId, this);
    }

    @Override
    public <V> ScheduledFuture<V> scheduleWithCron(Task<V> task, String cronExpression) {
        checkStarted();

        String taskId = task.getTaskId();
        if (taskInfoMap.containsKey(taskId)) {
            logger.warn("Task {} already exists in scheduler", taskId);
            return null;
        }

        // 验证Cron表达式
        CronExpression cron;
        try {
            cron = new CronExpression(cronExpression);
        } catch (ParseException e) {
            logger.error("Invalid cron expression: {}", cronExpression, e);
            throw new IllegalArgumentException("Invalid cron expression: " + cronExpression, e);
        }

        task.setStatus(TaskStatus.SCHEDULED);

        TaskInfo taskInfo = new TaskInfo(task, ScheduleType.CRON);
        taskInfo.setCronExpression(cronExpression);
        taskInfo.setCron(cron);

        // 计算下一次执行时间
        Date nextExecuteTime = cron.getNextValidTime();
        if (nextExecuteTime == null) {
            logger.error("Cron expression {} has no next execution time", cronExpression);
            throw new IllegalArgumentException("Cron expression has no next execution time: " + cronExpression);
        }
        taskInfo.setNextExecuteTime(nextExecuteTime.getTime());

        taskInfoMap.put(taskId, taskInfo);

        logger.info("Task {} scheduled with cron expression: {}", taskId, cronExpression);

        return new TaskFutureWrapper<>(taskId, this);
    }

    @Override
    public <V> ScheduledFuture<V> schedule(Task<V> task) {
        checkStarted();

        TaskConfig config = task.getTaskConfig();
        if (config == null) {
            return submit(task);
        }

        if (config.isCronScheduled()) {
            return scheduleWithCron(task, config.getCronExpression());
        } else if (config.isFixedDelayScheduled()) {
            return scheduleWithFixedDelay(task, config.getInitialDelay(), config.getFixedDelay(), 
                    TimeUnit.MILLISECONDS);
        } else if (config.isFixedRateScheduled()) {
            return scheduleAtFixedRate(task, config.getInitialDelay(), config.getFixedRate(), 
                    TimeUnit.MILLISECONDS);
        } else if (config.getInitialDelay() > 0) {
            return schedule(task, config.getInitialDelay(), TimeUnit.MILLISECONDS);
        } else {
            return submit(task);
        }
    }

    @Override
    public boolean cancel(String taskId, boolean mayInterruptIfRunning) {
        TaskInfo taskInfo = taskInfoMap.get(taskId);
        if (taskInfo == null) {
            logger.warn("Task {} not found for cancellation", taskId);
            return false;
        }

        Task<?> task = taskInfo.getTask();
        TaskStatus currentStatus = task.getStatus();

        if (currentStatus == TaskStatus.RUNNING) {
            if (mayInterruptIfRunning) {
                // 尝试中断运行中的任务
                logger.info("Interrupting running task: {}", taskId);
                task.setStatus(TaskStatus.CANCELLED);
                taskInfoMap.remove(taskId);
                delayedTaskQueue.remove(taskId);
                return true;
            } else {
                logger.warn("Task {} is running, but mayInterruptIfRunning is false", taskId);
                return false;
            }
        }

        // 取消调度中的任务
        task.setStatus(TaskStatus.CANCELLED);
        taskInfoMap.remove(taskId);
        delayedTaskQueue.remove(taskId);

        logger.info("Task {} cancelled", taskId);
        return true;
    }

    @Override
    public boolean pause(String taskId) {
        TaskInfo taskInfo = taskInfoMap.get(taskId);
        if (taskInfo == null) {
            logger.warn("Task {} not found for pause", taskId);
            return false;
        }

        Task<?> task = taskInfo.getTask();
        TaskStatus currentStatus = task.getStatus();

        if (currentStatus == TaskStatus.RUNNING) {
            logger.warn("Cannot pause running task: {}", taskId);
            return false;
        }

        if (currentStatus == TaskStatus.PAUSED) {
            logger.warn("Task {} is already paused", taskId);
            return false;
        }

        // 暂停任务
        task.setStatus(TaskStatus.PAUSED);
        taskInfo.setPaused(true);

        // 从延迟队列中移除
        delayedTaskQueue.remove(taskId);

        logger.info("Task {} paused", taskId);
        return true;
    }

    @Override
    public boolean resume(String taskId) {
        TaskInfo taskInfo = taskInfoMap.get(taskId);
        if (taskInfo == null) {
            logger.warn("Task {} not found for resume", taskId);
            return false;
        }

        Task<?> task = taskInfo.getTask();
        TaskStatus currentStatus = task.getStatus();

        if (currentStatus != TaskStatus.PAUSED) {
            logger.warn("Task {} is not paused, cannot resume", taskId);
            return false;
        }

        taskInfo.setPaused(false);
        task.setStatus(TaskStatus.SCHEDULED);

        // 根据调度类型重新计算执行时间
        rescheduleTask(taskInfo);

        logger.info("Task {} resumed", taskId);
        return true;
    }

    @Override
    public TaskStatus getTaskStatus(String taskId) {
        TaskInfo taskInfo = taskInfoMap.get(taskId);
        if (taskInfo != null) {
            return taskInfo.getTask().getStatus();
        }
        return null;
    }

    @Override
    public Collection<String> getScheduledTaskIds() {
        return new ArrayList<>(taskInfoMap.keySet());
    }

    @Override
    public boolean exists(String taskId) {
        return taskInfoMap.containsKey(taskId);
    }

    /**
     * 检查调度器是否已启动
     */
    private void checkStarted() {
        if (!started.get()) {
            throw new IllegalStateException("Scheduler is not started");
        }
        if (shutdown.get()) {
            throw new IllegalStateException("Scheduler is shutdown");
        }
    }

    /**
     * 处理Cron任务
     */
    private void processCronTasks() {
        try {
            long now = System.currentTimeMillis();
            
            for (Map.Entry<String, TaskInfo> entry : taskInfoMap.entrySet()) {
                TaskInfo taskInfo = entry.getValue();
                
                if (taskInfo.getScheduleType() != ScheduleType.CRON) {
                    continue;
                }
                
                if (taskInfo.isPaused()) {
                    continue;
                }
                
                Task<?> task = taskInfo.getTask();
                if (task.getStatus() == TaskStatus.RUNNING) {
                    // 如果任务正在运行且不允许并发，跳过
                    if (!task.getTaskConfig().isAllowConcurrent()) {
                        continue;
                    }
                }
                
                // 检查是否到了执行时间
                long nextExecuteTime = taskInfo.getNextExecuteTime();
                if (now >= nextExecuteTime) {
                    // 提交任务执行
                    submitTaskForExecution(task);
                    
                    // 计算下一次执行时间
                    CronExpression cron = taskInfo.getCron();
                    if (cron != null) {
                        Date nextTime = cron.getNextValidTimeAfter(new Date(now));
                        if (nextTime != null) {
                            taskInfo.setNextExecuteTime(nextTime.getTime());
                        } else {
                            // 没有下一次执行时间，移除任务
                            logger.info("Task {} has no more cron executions, removing", entry.getKey());
                            taskInfoMap.remove(entry.getKey());
                        }
                    }
                }
            }
        } catch (Exception e) {
            logger.error("Error processing cron tasks", e);
        }
    }

    /**
     * 任务分发线程
     * 从延迟队列中取出到期的任务并执行
     */
    private void dispatchTasks() {
        while (!shutdown.get() && !Thread.currentThread().isInterrupted()) {
            try {
                // 从延迟队列中获取任务（阻塞）
                Task<?> task = delayedTaskQueue.take();
                
                if (task == null) {
                    continue;
                }
                
                String taskId = task.getTaskId();
                TaskInfo taskInfo = taskInfoMap.get(taskId);
                
                if (taskInfo == null) {
                    logger.warn("Task info not found for task: {}", taskId);
                    continue;
                }
                
                if (taskInfo.isPaused()) {
                    logger.debug("Task {} is paused, skipping execution", taskId);
                    continue;
                }
                
                // 提交任务执行
                submitTaskForExecution(task);
                
                // 如果是固定延迟或固定频率任务，需要重新调度
                if (taskInfo.getScheduleType() == ScheduleType.FIXED_DELAY ||
                    taskInfo.getScheduleType() == ScheduleType.FIXED_RATE) {
                    rescheduleTask(taskInfo);
                }
                
            } catch (InterruptedException e) {
                if (!shutdown.get()) {
                    logger.warn("Task dispatcher interrupted", e);
                }
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("Error in task dispatcher", e);
            }
        }
    }

    /**
     * 提交任务执行
     *
     * @param task 要执行的任务
     */
    private void submitTaskForExecution(Task<?> task) {
        // 检查任务状态
        if (task.getStatus() == TaskStatus.CANCELLED || task.getStatus() == TaskStatus.PAUSED) {
            logger.debug("Task {} is cancelled or paused, skipping execution", task.getTaskId());
            return;
        }
        
        // 检查是否允许并发执行
        TaskConfig config = task.getTaskConfig();
        if (task.getStatus() == TaskStatus.RUNNING && !config.isAllowConcurrent()) {
            logger.warn("Task {} is already running and concurrent execution is not allowed", 
                    task.getTaskId());
            return;
        }
        
        // 提交到执行器
        executorService.submit(() -> {
            try {
                task.call();
            } catch (Exception e) {
                // 任务执行失败，检查是否需要重试
                handleTaskFailure(task, e);
            }
        });
    }

    /**
     * 处理任务失败
     *
     * @param task      失败的任务
     * @param exception 异常
     */
    private void handleTaskFailure(Task<?> task, Exception exception) {
        TaskContext context = task.getContext();
        TaskConfig config = task.getTaskConfig();
        
        // 检查是否需要重试
        int maxRetry = config.getMaxRetryCount();
        int currentRetry = context.getRetryCount();
        
        if (currentRetry < maxRetry) {
            // 可以重试
            context.incrementRetryCount();
            logger.info("Task {} failed, retrying (attempt {}/{})", 
                    task.getTaskId(), currentRetry + 1, maxRetry);
            
            // 延迟后重新执行
            long retryDelay = config.getRetryInterval();
            String taskId = task.getTaskId();
            TaskInfo taskInfo = taskInfoMap.get(taskId);
            
            if (taskInfo != null) {
                long nextExecuteTime = System.currentTimeMillis() + retryDelay;
                taskInfo.setNextExecuteTime(nextExecuteTime);
                delayedTaskQueue.offer(task, nextExecuteTime);
            } else {
                // 重新添加到队列
                delayedTaskQueue.offer(task, retryDelay, TimeUnit.MILLISECONDS);
            }
            
            // 重置任务状态
            task.setStatus(TaskStatus.SCHEDULED);
        } else {
            // 重试次数已用完
            logger.error("Task {} failed after {} retries", 
                    task.getTaskId(), maxRetry, exception);
            
            // 触发告警
            if (config.isAlertOnFailure()) {
                triggerAlert(task, exception);
            }
        }
    }

    /**
     * 触发告警
     *
     * @param task      失败的任务
     * @param exception 异常
     */
    private void triggerAlert(Task<?> task, Exception exception) {
        // 这里可以扩展为发送邮件、短信、钉钉等告警方式
        logger.error("ALERT: Task {} ({}) failed. Exception: {}", 
                task.getTaskName(), task.getTaskId(), exception.getMessage());
    }

    /**
     * 重新调度任务
     *
     * @param taskInfo 任务信息
     */
    private void rescheduleTask(TaskInfo taskInfo) {
        Task<?> task = taskInfo.getTask();
        String taskId = task.getTaskId();
        
        long now = System.currentTimeMillis();
        long nextExecuteTime;
        
        switch (taskInfo.getScheduleType()) {
            case FIXED_DELAY:
                // 固定延迟：从当前时间开始计算延迟
                nextExecuteTime = now + taskInfo.getTimeUnit().toMillis(taskInfo.getDelay());
                break;
                
            case FIXED_RATE:
                // 固定频率：从上一次计划执行时间开始计算
                nextExecuteTime = taskInfo.getNextExecuteTime() + 
                        taskInfo.getTimeUnit().toMillis(taskInfo.getPeriod());
                if (nextExecuteTime < now) {
                    // 如果已经错过了，设置为现在
                    nextExecuteTime = now;
                }
                break;
                
            case CRON:
                // Cron任务已经在processCronTasks中处理
                return;
                
            default:
                // 单次任务，不需要重新调度
                taskInfoMap.remove(taskId);
                return;
        }
        
        taskInfo.setNextExecuteTime(nextExecuteTime);
        delayedTaskQueue.offer(task, nextExecuteTime);
        
        logger.debug("Task {} rescheduled to execute at {}", taskId, new Date(nextExecuteTime));
    }

    /**
     * 调度类型枚举
     */
    private enum ScheduleType {
        /** 单次执行 */
        ONCE,
        /** 延迟执行 */
        DELAYED,
        /** 固定延迟 */
        FIXED_DELAY,
        /** 固定频率 */
        FIXED_RATE,
        /** Cron表达式 */
        CRON
    }

    /**
     * 任务信息类
     * 存储任务的调度相关信息
     */
    private static class TaskInfo {
        private final Task<?> task;
        private final ScheduleType scheduleType;
        
        private String cronExpression;
        private CronExpression cron;
        private long initialDelay;
        private long delay;
        private long period;
        private TimeUnit timeUnit;
        private long nextExecuteTime;
        private boolean paused;

        public TaskInfo(Task<?> task, ScheduleType scheduleType) {
            this.task = task;
            this.scheduleType = scheduleType;
            this.paused = false;
        }

        public Task<?> getTask() {
            return task;
        }

        public ScheduleType getScheduleType() {
            return scheduleType;
        }

        public String getCronExpression() {
            return cronExpression;
        }

        public void setCronExpression(String cronExpression) {
            this.cronExpression = cronExpression;
        }

        public CronExpression getCron() {
            return cron;
        }

        public void setCron(CronExpression cron) {
            this.cron = cron;
        }

        public long getInitialDelay() {
            return initialDelay;
        }

        public void setInitialDelay(long initialDelay) {
            this.initialDelay = initialDelay;
        }

        public long getDelay() {
            return delay;
        }

        public void setDelay(long delay) {
            this.delay = delay;
        }

        public long getPeriod() {
            return period;
        }

        public void setPeriod(long period) {
            this.period = period;
        }

        public TimeUnit getTimeUnit() {
            return timeUnit;
        }

        public void setTimeUnit(TimeUnit timeUnit) {
            this.timeUnit = timeUnit;
        }

        public long getNextExecuteTime() {
            return nextExecuteTime;
        }

        public void setNextExecuteTime(long nextExecuteTime) {
            this.nextExecuteTime = nextExecuteTime;
        }

        public boolean isPaused() {
            return paused;
        }

        public void setPaused(boolean paused) {
            this.paused = paused;
        }
    }

    /**
     * 任务Future包装器
     */
    private static class TaskFutureWrapper<V> implements ScheduledFuture<V> {
        private final String taskId;
        private final TaskSchedulerImpl scheduler;

        public TaskFutureWrapper(String taskId, TaskSchedulerImpl scheduler) {
            this.taskId = taskId;
            this.scheduler = scheduler;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            TaskInfo taskInfo = scheduler.taskInfoMap.get(taskId);
            if (taskInfo != null) {
                long delay = taskInfo.getNextExecuteTime() - System.currentTimeMillis();
                return unit.convert(Math.max(0, delay), TimeUnit.MILLISECONDS);
            }
            return 0;
        }

        @Override
        public int compareTo(Delayed o) {
            return Long.compare(getDelay(TimeUnit.MILLISECONDS), o.getDelay(TimeUnit.MILLISECONDS));
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return scheduler.cancel(taskId, mayInterruptIfRunning);
        }

        @Override
        public boolean isCancelled() {
            TaskStatus status = scheduler.getTaskStatus(taskId);
            return status == TaskStatus.CANCELLED;
        }

        @Override
        public boolean isDone() {
            TaskStatus status = scheduler.getTaskStatus(taskId);
            return status == TaskStatus.SUCCESS || 
                   status == TaskStatus.FAILED || 
                   status == TaskStatus.CANCELLED ||
                   status == TaskStatus.TIMEOUT;
        }

        @Override
        public V get() throws InterruptedException, ExecutionException {
            throw new UnsupportedOperationException("Blocking get is not supported");
        }

        @Override
        public V get(long timeout, TimeUnit unit) throws InterruptedException, 
                ExecutionException, TimeoutException {
            throw new UnsupportedOperationException("Blocking get is not supported");
        }
    }
}
