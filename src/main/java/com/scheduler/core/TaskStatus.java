package com.scheduler.core;

/**
 * 任务状态枚举
 * 定义任务在生命周期中的各种状态
 */
public enum TaskStatus {
    /**
     * 任务已创建，但尚未调度
     */
    PENDING,

    /**
     * 任务已调度，等待执行
     */
    SCHEDULED,

    /**
     * 任务正在执行
     */
    RUNNING,

    /**
     * 任务执行成功
     */
    SUCCESS,

    /**
     * 任务执行失败
     */
    FAILED,

    /**
     * 任务被取消
     */
    CANCELLED,

    /**
     * 任务被暂停
     */
    PAUSED,

    /**
     * 任务执行超时
     */
    TIMEOUT
}
