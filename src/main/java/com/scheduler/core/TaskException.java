package com.scheduler.core;

/**
 * 任务异常基类
 * 所有任务相关异常的父类
 */
public class TaskException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /**
     * 任务ID
     */
    private final String taskId;

    /**
     * 任务名称
     */
    private final String taskName;

    /**
     * 构造函数
     *
     * @param message 异常消息
     */
    public TaskException(String message) {
        super(message);
        this.taskId = null;
        this.taskName = null;
    }

    /**
     * 构造函数
     *
     * @param taskId  任务ID
     * @param message 异常消息
     */
    public TaskException(String taskId, String message) {
        super(message);
        this.taskId = taskId;
        this.taskName = null;
    }

    /**
     * 构造函数
     *
     * @param taskId   任务ID
     * @param taskName 任务名称
     * @param message  异常消息
     */
    public TaskException(String taskId, String taskName, String message) {
        super(message);
        this.taskId = taskId;
        this.taskName = taskName;
    }

    /**
     * 构造函数
     *
     * @param message 异常消息
     * @param cause   根本原因
     */
    public TaskException(String message, Throwable cause) {
        super(message, cause);
        this.taskId = null;
        this.taskName = null;
    }

    /**
     * 构造函数
     *
     * @param taskId  任务ID
     * @param message 异常消息
     * @param cause   根本原因
     */
    public TaskException(String taskId, String message, Throwable cause) {
        super(message, cause);
        this.taskId = taskId;
        this.taskName = null;
    }

    /**
     * 构造函数
     *
     * @param taskId   任务ID
     * @param taskName 任务名称
     * @param message  异常消息
     * @param cause    根本原因
     */
    public TaskException(String taskId, String taskName, String message, Throwable cause) {
        super(message, cause);
        this.taskId = taskId;
        this.taskName = taskName;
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
     * 获取任务名称
     *
     * @return 任务名称
     */
    public String getTaskName() {
        return taskName;
    }

    @Override
    public String getMessage() {
        StringBuilder sb = new StringBuilder();
        if (taskId != null) {
            sb.append("Task [").append(taskId);
            if (taskName != null) {
                sb.append(" - ").append(taskName);
            }
            sb.append("] ");
        }
        sb.append(super.getMessage());
        return sb.toString();
    }
}
