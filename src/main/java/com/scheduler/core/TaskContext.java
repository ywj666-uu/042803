package com.scheduler.core;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 任务执行上下文
 * 用于存储任务执行过程中的上下文信息
 */
public class TaskContext implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 任务ID
     */
    private final String taskId;

    /**
     * 任务开始执行时间
     */
    private long startTime;

    /**
     * 任务结束执行时间
     */
    private long endTime;

    /**
     * 当前重试次数
     */
    private int retryCount;

    /**
     * 上次执行异常
     */
    private Throwable lastException;

    /**
     * 执行过程中产生的数据
     */
    private final Map<String, Object> attributes;

    /**
     * 构造函数
     *
     * @param taskId 任务ID
     */
    public TaskContext(String taskId) {
        this.taskId = taskId;
        this.attributes = new HashMap<>();
        this.retryCount = 0;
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
     * 获取任务开始执行时间
     *
     * @return 开始时间（毫秒）
     */
    public long getStartTime() {
        return startTime;
    }

    /**
     * 设置任务开始执行时间
     *
     * @param startTime 开始时间（毫秒）
     */
    public void setStartTime(long startTime) {
        this.startTime = startTime;
    }

    /**
     * 获取任务结束执行时间
     *
     * @return 结束时间（毫秒）
     */
    public long getEndTime() {
        return endTime;
    }

    /**
     * 设置任务结束执行时间
     *
     * @param endTime 结束时间（毫秒）
     */
    public void setEndTime(long endTime) {
        this.endTime = endTime;
    }

    /**
     * 获取任务执行耗时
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
     * 获取当前重试次数
     *
     * @return 重试次数
     */
    public int getRetryCount() {
        return retryCount;
    }

    /**
     * 增加重试次数
     */
    public void incrementRetryCount() {
        this.retryCount++;
    }

    /**
     * 获取上次执行异常
     *
     * @return 异常对象
     */
    public Throwable getLastException() {
        return lastException;
    }

    /**
     * 设置上次执行异常
     *
     * @param lastException 异常对象
     */
    public void setLastException(Throwable lastException) {
        this.lastException = lastException;
    }

    /**
     * 设置属性
     *
     * @param key   属性键
     * @param value 属性值
     */
    public void setAttribute(String key, Object value) {
        attributes.put(key, value);
    }

    /**
     * 获取属性
     *
     * @param key 属性键
     * @return 属性值
     */
    public Object getAttribute(String key) {
        return attributes.get(key);
    }

    /**
     * 获取属性（带默认值）
     *
     * @param key          属性键
     * @param defaultValue 默认值
     * @param <T>          属性类型
     * @return 属性值或默认值
     */
    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String key, T defaultValue) {
        Object value = attributes.get(key);
        return value != null ? (T) value : defaultValue;
    }

    /**
     * 检查是否包含指定属性
     *
     * @param key 属性键
     * @return 是否包含
     */
    public boolean hasAttribute(String key) {
        return attributes.containsKey(key);
    }

    /**
     * 移除属性
     *
     * @param key 属性键
     * @return 被移除的属性值
     */
    public Object removeAttribute(String key) {
        return attributes.remove(key);
    }

    /**
     * 清除所有属性
     */
    public void clearAttributes() {
        attributes.clear();
    }
}
