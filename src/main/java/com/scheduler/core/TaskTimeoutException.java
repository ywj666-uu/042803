package com.scheduler.core;

/**
 * 任务超时异常
 * 当任务执行超时时抛出
 */
public class TaskTimeoutException extends TaskException {
    private static final long serialVersionUID = 1L;

    /**
     * 超时时间（毫秒）
     */
    private final long timeout;

    /**
     * 实际执行时间（毫秒）
     */
    private final long actualExecutionTime;

    /**
     * 构造函数
     *
     * @param message 异常消息
     */
    public TaskTimeoutException(String message) {
        super(message);
        this.timeout = 0;
        this.actualExecutionTime = 0;
    }

    /**
     * 构造函数
     *
     * @param taskId  任务ID
     * @param message 异常消息
     */
    public TaskTimeoutException(String taskId, String message) {
        super(taskId, message);
        this.timeout = 0;
        this.actualExecutionTime = 0;
    }

    /**
     * 构造函数
     *
     * @param taskId              任务ID
     * @param message             异常消息
     * @param timeout             超时时间（毫秒）
     * @param actualExecutionTime 实际执行时间（毫秒）
     */
    public TaskTimeoutException(String taskId, String message, long timeout, long actualExecutionTime) {
        super(taskId, message);
        this.timeout = timeout;
        this.actualExecutionTime = actualExecutionTime;
    }

    /**
     * 构造函数
     *
     * @param taskId   任务ID
     * @param taskName 任务名称
     * @param message  异常消息
     * @param timeout  超时时间（毫秒）
     */
    public TaskTimeoutException(String taskId, String taskName, String message, long timeout) {
        super(taskId, taskName, message);
        this.timeout = timeout;
        this.actualExecutionTime = 0;
    }

    /**
     * 获取超时时间
     *
     * @return 超时时间（毫秒）
     */
    public long getTimeout() {
        return timeout;
    }

    /**
     * 获取实际执行时间
     *
     * @return 实际执行时间（毫秒）
     */
    public long getActualExecutionTime() {
        return actualExecutionTime;
    }

    @Override
    public String getMessage() {
        StringBuilder sb = new StringBuilder();
        sb.append(super.getMessage());
        if (timeout > 0) {
            sb.append(" (timeout: ").append(timeout).append("ms");
            if (actualExecutionTime > 0) {
                sb.append(", actual: ").append(actualExecutionTime).append("ms");
            }
            sb.append(")");
        }
        return sb.toString();
    }
}
