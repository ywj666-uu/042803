package com.scheduler.core;

import java.util.concurrent.Callable;

/**
 * 任务接口
 * 定义任务的基本行为和属性
 *
 * @param <V> 任务执行结果类型
 */
public interface Task<V> extends Callable<V> {

    /**
     * 获取任务唯一标识
     *
     * @return 任务ID
     */
    String getTaskId();

    /**
     * 获取任务名称
     *
     * @return 任务名称
     */
    String getTaskName();

    /**
     * 获取任务描述
     *
     * @return 任务描述
     */
    String getDescription();

    /**
     * 获取任务配置
     *
     * @return 任务配置
     */
    TaskConfig getTaskConfig();

    /**
     * 获取任务当前状态
     *
     * @return 任务状态
     */
    TaskStatus getStatus();

    /**
     * 设置任务状态
     *
     * @param status 新的任务状态
     */
    void setStatus(TaskStatus status);

    /**
     * 获取任务执行上下文
     *
     * @return 任务执行上下文
     */
    TaskContext getContext();

    /**
     * 执行任务
     *
     * @return 任务执行结果
     * @throws Exception 执行过程中可能抛出的异常
     */
    @Override
    V call() throws Exception;
}
