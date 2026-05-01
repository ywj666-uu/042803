package com.scheduler.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 抽象任务类
 * 提供任务的基础实现
 *
 * @param <V> 任务执行结果类型
 */
public abstract class AbstractTask<V> implements Task<V> {
    private static final Logger logger = LoggerFactory.getLogger(AbstractTask.class);

    /**
     * 任务唯一标识
     */
    protected final String taskId;

    /**
     * 任务名称
     */
    protected final String taskName;

    /**
     * 任务描述
     */
    protected String description;

    /**
     * 任务配置
     */
    protected TaskConfig taskConfig;

    /**
     * 任务状态（原子引用，线程安全）
     */
    protected final AtomicReference<TaskStatus> status;

    /**
     * 任务执行上下文
     */
    protected TaskContext context;

    /**
     * 默认构造函数
     * 自动生成任务ID和默认名称
     */
    public AbstractTask() {
        this(UUID.randomUUID().toString(), "Task-" + System.currentTimeMillis());
    }

    /**
     * 构造函数
     *
     * @param taskId   任务ID
     * @param taskName 任务名称
     */
    public AbstractTask(String taskId, String taskName) {
        this.taskId = taskId;
        this.taskName = taskName;
        this.status = new AtomicReference<>(TaskStatus.PENDING);
        this.context = new TaskContext(taskId);
        this.taskConfig = new TaskConfig();
    }

    /**
     * 执行任务的核心逻辑
     * 子类需要实现此方法来定义具体的任务行为
     *
     * @return 任务执行结果
     * @throws Exception 执行过程中可能抛出的异常
     */
    protected abstract V execute() throws Exception;

    /**
     * 执行任务（Callable接口实现）
     * 包含了任务执行的生命周期管理
     *
     * @return 任务执行结果
     * @throws Exception 执行过程中可能抛出的异常
     */
    @Override
    public final V call() throws Exception {
        // 检查任务状态
        if (status.get() == TaskStatus.CANCELLED) {
            throw new TaskCancelledException("Task has been cancelled");
        }

        // 更新任务状态为运行中
        if (!status.compareAndSet(TaskStatus.SCHEDULED, TaskStatus.RUNNING) &&
            !status.compareAndSet(TaskStatus.PENDING, TaskStatus.RUNNING)) {
            logger.warn("Task {} is not in a schedulable state: {}", taskId, status.get());
            throw new IllegalStateException("Task is not in a schedulable state");
        }

        // 记录开始时间
        context.setStartTime(System.currentTimeMillis());

        try {
            logger.debug("Starting task: {} ({})", taskName, taskId);
            
            // 执行任务核心逻辑
            V result = execute();
            
            // 任务执行成功
            context.setEndTime(System.currentTimeMillis());
            status.set(TaskStatus.SUCCESS);
            
            logger.info("Task completed successfully: {} ({}) in {}ms", 
                    taskName, taskId, context.getExecutionTime());
            
            return result;
            
        } catch (Exception e) {
            // 任务执行失败
            context.setEndTime(System.currentTimeMillis());
            context.setLastException(e);
            status.set(TaskStatus.FAILED);
            
            logger.error("Task execution failed: {} ({})", taskName, taskId, e);
            throw e;
        }
    }

    @Override
    public String getTaskId() {
        return taskId;
    }

    @Override
    public String getTaskName() {
        return taskName;
    }

    @Override
    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    @Override
    public TaskConfig getTaskConfig() {
        return taskConfig;
    }

    public void setTaskConfig(TaskConfig taskConfig) {
        this.taskConfig = taskConfig;
    }

    @Override
    public TaskStatus getStatus() {
        return status.get();
    }

    @Override
    public void setStatus(TaskStatus status) {
        this.status.set(status);
    }

    /**
     * 尝试以原子方式更新任务状态
     *
     * @param expected 期望的当前状态
     * @param newStatus 新的状态
     * @return 是否更新成功
     */
    public boolean compareAndSetStatus(TaskStatus expected, TaskStatus newStatus) {
        return status.compareAndSet(expected, newStatus);
    }

    @Override
    public TaskContext getContext() {
        return context;
    }

    /**
     * 判断任务是否可以执行
     *
     * @return 是否可以执行
     */
    public boolean isExecutable() {
        TaskStatus currentStatus = status.get();
        return currentStatus == TaskStatus.PENDING || 
               currentStatus == TaskStatus.SCHEDULED ||
               currentStatus == TaskStatus.PAUSED;
    }

    /**
     * 判断任务是否已完成（成功、失败或取消）
     *
     * @return 是否已完成
     */
    public boolean isDone() {
        TaskStatus currentStatus = status.get();
        return currentStatus == TaskStatus.SUCCESS ||
               currentStatus == TaskStatus.FAILED ||
               currentStatus == TaskStatus.CANCELLED ||
               currentStatus == TaskStatus.TIMEOUT;
    }

    /**
     * 判断任务是否正在运行
     *
     * @return 是否正在运行
     */
    public boolean isRunning() {
        return status.get() == TaskStatus.RUNNING;
    }

    @Override
    public String toString() {
        return "AbstractTask{" +
                "taskId='" + taskId + '\'' +
                ", taskName='" + taskName + '\'' +
                ", status=" + status.get() +
                '}';
    }
}
