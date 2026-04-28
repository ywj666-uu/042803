package com.scheduler.core;

import java.io.Serializable;

/**
 * 任务执行结果
 * 封装任务执行的结果信息
 *
 * @param <V> 结果类型
 */
public class TaskResult<V> implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 任务ID
     */
    private final String taskId;

    /**
     * 任务执行状态
     */
    private final TaskStatus status;

    /**
     * 执行结果数据
     */
    private final V result;

    /**
     * 执行过程中的异常
     */
    private final Throwable exception;

    /**
     * 开始执行时间
     */
    private final long startTime;

    /**
     * 结束执行时间
     */
    private final long endTime;

    /**
     * 重试次数
     */
    private final int retryCount;

    /**
     * 构造函数
     *
     * @param taskId     任务ID
     * @param status     任务状态
     * @param result     执行结果
     * @param exception  异常信息
     * @param startTime  开始时间
     * @param endTime    结束时间
     * @param retryCount 重试次数
     */
    public TaskResult(String taskId, TaskStatus status, V result, Throwable exception,
                      long startTime, long endTime, int retryCount) {
        this.taskId = taskId;
        this.status = status;
        this.result = result;
        this.exception = exception;
        this.startTime = startTime;
        this.endTime = endTime;
        this.retryCount = retryCount;
    }

    /**
     * 创建成功结果
     *
     * @param taskId     任务ID
     * @param result     执行结果
     * @param startTime  开始时间
     * @param endTime    结束时间
     * @param retryCount 重试次数
     * @param <V>        结果类型
     * @return 任务结果
     */
    public static <V> TaskResult<V> success(String taskId, V result,
                                             long startTime, long endTime, int retryCount) {
        return new TaskResult<>(taskId, TaskStatus.SUCCESS, result, null,
                startTime, endTime, retryCount);
    }

    /**
     * 创建失败结果
     *
     * @param taskId     任务ID
     * @param exception  异常信息
     * @param startTime  开始时间
     * @param endTime    结束时间
     * @param retryCount 重试次数
     * @param <V>        结果类型
     * @return 任务结果
     */
    public static <V> TaskResult<V> failure(String taskId, Throwable exception,
                                             long startTime, long endTime, int retryCount) {
        return new TaskResult<>(taskId, TaskStatus.FAILED, null, exception,
                startTime, endTime, retryCount);
    }

    /**
     * 创建超时结果
     *
     * @param taskId     任务ID
     * @param startTime  开始时间
     * @param endTime    结束时间
     * @param retryCount 重试次数
     * @param <V>        结果类型
     * @return 任务结果
     */
    public static <V> TaskResult<V> timeout(String taskId, long startTime, long endTime, int retryCount) {
        return new TaskResult<>(taskId, TaskStatus.TIMEOUT, null,
                new TaskTimeoutException("Task execution timeout"),
                startTime, endTime, retryCount);
    }

    /**
     * 创建取消结果
     *
     * @param taskId     任务ID
     * @param startTime  开始时间
     * @param endTime    结束时间
     * @param retryCount 重试次数
     * @param <V>        结果类型
     * @return 任务结果
     */
    public static <V> TaskResult<V> cancelled(String taskId, long startTime, long endTime, int retryCount) {
        return new TaskResult<>(taskId, TaskStatus.CANCELLED, null, null,
                startTime, endTime, retryCount);
    }

    /**
     * 判断任务是否执行成功
     *
     * @return 是否成功
     */
    public boolean isSuccess() {
        return status == TaskStatus.SUCCESS;
    }

    /**
     * 判断任务是否执行失败
     *
     * @return 是否失败
     */
    public boolean isFailed() {
        return status == TaskStatus.FAILED || status == TaskStatus.TIMEOUT;
    }

    /**
     * 获取任务ID
     *
     * @return 任务ID
     */
    public String getTaskId() {
        return taskId;
    }

    /**
     * 获取任务状态
     *
     * @return 任务状态
     */
    public TaskStatus getStatus() {
        return status;
    }

    /**
     * 获取执行结果
     *
     * @return 执行结果
     */
    public V getResult() {
        return result;
    }

    /**
     * 获取异常信息
     *
     * @return 异常信息
     */
    public Throwable getException() {
        return exception;
    }

    /**
     * 获取开始时间
     *
     * @return 开始时间（毫秒）
     */
    public long getStartTime() {
        return startTime;
    }

    /**
     * 获取结束时间
     *
     * @return 结束时间（毫秒）
     */
    public long getEndTime() {
        return endTime;
    }

    /**
     * 获取执行耗时
     *
     * @return 耗时（毫秒）
     */
    public long getExecutionTime() {
        if (endTime > 0 && startTime > 0) {
            return endTime - startTime;
        }
        return 0;
    }

    /**
     * 获取重试次数
     *
     * @return 重试次数
     */
    public int getRetryCount() {
        return retryCount;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("TaskResult{")
                .append("taskId='").append(taskId).append('\'')
                .append(", status=").append(status)
                .append(", executionTime=").append(getExecutionTime()).append("ms")
                .append(", retryCount=").append(retryCount);
        if (exception != null) {
            sb.append(", exception=").append(exception.getClass().getSimpleName())
                    .append(": ").append(exception.getMessage());
        }
        sb.append('}');
        return sb.toString();
    }
}
