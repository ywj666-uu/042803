package com.scheduler.core;

/**
 * 任务取消异常
 * 当任务被取消时抛出
 */
public class TaskCancelledException extends TaskException {
    private static final long serialVersionUID = 1L;

    /**
     * 构造函数
     *
     * @param message 异常消息
     */
    public TaskCancelledException(String message) {
        super(message);
    }

    /**
     * 构造函数
     *
     * @param taskId  任务ID
     * @param message 异常消息
     */
    public TaskCancelledException(String taskId, String message) {
        super(taskId, message);
    }

    /**
     * 构造函数
     *
     * @param taskId   任务ID
     * @param taskName 任务名称
     * @param message  异常消息
     */
    public TaskCancelledException(String taskId, String taskName, String message) {
        super(taskId, taskName, message);
    }
}
