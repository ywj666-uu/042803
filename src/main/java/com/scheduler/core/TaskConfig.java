package com.scheduler.core;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 任务配置类
 * 用于配置任务的执行参数
 */
public class TaskConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * Cron表达式
     */
    private String cronExpression;

    /**
     * 固定延迟执行（毫秒）
     */
    private long fixedDelay = -1;

    /**
     * 固定频率执行（毫秒）
     */
    private long fixedRate = -1;

    /**
     * 初始延迟（毫秒）
     */
    private long initialDelay = 0;

    /**
     * 最大重试次数
     */
    private int maxRetryCount = 0;

    /**
     * 重试间隔（毫秒）
     */
    private long retryInterval = 1000;

    /**
     * 任务超时时间（毫秒）
     */
    private long timeout = 30000;

    /**
     * 任务优先级
     */
    private int priority = 5;

    /**
     * 依赖的任务ID列表
     */
    private List<String> dependencies = new ArrayList<>();

    /**
     * 是否启用任务
     */
    private boolean enabled = true;

    /**
     * 是否允许并发执行
     */
    private boolean allowConcurrent = false;

    /**
     * 任务执行失败时是否触发告警
     */
    private boolean alertOnFailure = true;

    /**
     * 任务超时时间单位
     */
    private TimeUnit timeoutUnit = TimeUnit.MILLISECONDS;

    /**
     * 默认构造函数
     */
    public TaskConfig() {
    }

    /**
     * 使用Cron表达式创建配置
     *
     * @param cronExpression Cron表达式
     */
    public TaskConfig(String cronExpression) {
        this.cronExpression = cronExpression;
    }

    /**
     * 创建固定延迟配置
     *
     * @param fixedDelay 固定延迟
     * @param unit       时间单位
     * @return 任务配置
     */
    public static TaskConfig withFixedDelay(long fixedDelay, TimeUnit unit) {
        TaskConfig config = new TaskConfig();
        config.fixedDelay = unit.toMillis(fixedDelay);
        return config;
    }

    /**
     * 创建固定频率配置
     *
     * @param fixedRate 固定频率
     * @param unit      时间单位
     * @return 任务配置
     */
    public static TaskConfig withFixedRate(long fixedRate, TimeUnit unit) {
        TaskConfig config = new TaskConfig();
        config.fixedRate = unit.toMillis(fixedRate);
        return config;
    }

    /**
     * 创建单次执行配置
     *
     * @param delay 延迟时间
     * @param unit  时间单位
     * @return 任务配置
     */
    public static TaskConfig withDelay(long delay, TimeUnit unit) {
        TaskConfig config = new TaskConfig();
        config.initialDelay = unit.toMillis(delay);
        return config;
    }

    public String getCronExpression() {
        return cronExpression;
    }

    public TaskConfig setCronExpression(String cronExpression) {
        this.cronExpression = cronExpression;
        return this;
    }

    public long getFixedDelay() {
        return fixedDelay;
    }

    public TaskConfig setFixedDelay(long fixedDelay) {
        this.fixedDelay = fixedDelay;
        return this;
    }

    public TaskConfig setFixedDelay(long fixedDelay, TimeUnit unit) {
        this.fixedDelay = unit.toMillis(fixedDelay);
        return this;
    }

    public long getFixedRate() {
        return fixedRate;
    }

    public TaskConfig setFixedRate(long fixedRate) {
        this.fixedRate = fixedRate;
        return this;
    }

    public TaskConfig setFixedRate(long fixedRate, TimeUnit unit) {
        this.fixedRate = unit.toMillis(fixedRate);
        return this;
    }

    public long getInitialDelay() {
        return initialDelay;
    }

    public TaskConfig setInitialDelay(long initialDelay) {
        this.initialDelay = initialDelay;
        return this;
    }

    public TaskConfig setInitialDelay(long initialDelay, TimeUnit unit) {
        this.initialDelay = unit.toMillis(initialDelay);
        return this;
    }

    public int getMaxRetryCount() {
        return maxRetryCount;
    }

    public TaskConfig setMaxRetryCount(int maxRetryCount) {
        this.maxRetryCount = maxRetryCount;
        return this;
    }

    public long getRetryInterval() {
        return retryInterval;
    }

    public TaskConfig setRetryInterval(long retryInterval) {
        this.retryInterval = retryInterval;
        return this;
    }

    public TaskConfig setRetryInterval(long retryInterval, TimeUnit unit) {
        this.retryInterval = unit.toMillis(retryInterval);
        return this;
    }

    public long getTimeout() {
        return timeout;
    }

    public TaskConfig setTimeout(long timeout) {
        this.timeout = timeout;
        return this;
    }

    public TaskConfig setTimeout(long timeout, TimeUnit unit) {
        this.timeout = unit.toMillis(timeout);
        this.timeoutUnit = unit;
        return this;
    }

    public int getPriority() {
        return priority;
    }

    public TaskConfig setPriority(int priority) {
        if (priority < 1 || priority > 10) {
            throw new IllegalArgumentException("Priority must be between 1 and 10");
        }
        this.priority = priority;
        return this;
    }

    public List<String> getDependencies() {
        return dependencies;
    }

    public TaskConfig setDependencies(List<String> dependencies) {
        this.dependencies = dependencies;
        return this;
    }

    public TaskConfig addDependency(String taskId) {
        if (this.dependencies == null) {
            this.dependencies = new ArrayList<>();
        }
        this.dependencies.add(taskId);
        return this;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public TaskConfig setEnabled(boolean enabled) {
        this.enabled = enabled;
        return this;
    }

    public boolean isAllowConcurrent() {
        return allowConcurrent;
    }

    public TaskConfig setAllowConcurrent(boolean allowConcurrent) {
        this.allowConcurrent = allowConcurrent;
        return this;
    }

    public boolean isAlertOnFailure() {
        return alertOnFailure;
    }

    public TaskConfig setAlertOnFailure(boolean alertOnFailure) {
        this.alertOnFailure = alertOnFailure;
        return this;
    }

    public TimeUnit getTimeoutUnit() {
        return timeoutUnit;
    }

    /**
     * 判断是否使用Cron表达式调度
     *
     * @return 是否使用Cron
     */
    public boolean isCronScheduled() {
        return cronExpression != null && !cronExpression.isEmpty();
    }

    /**
     * 判断是否使用固定延迟调度
     *
     * @return 是否使用固定延迟
     */
    public boolean isFixedDelayScheduled() {
        return fixedDelay > 0;
    }

    /**
     * 判断是否使用固定频率调度
     *
     * @return 是否使用固定频率
     */
    public boolean isFixedRateScheduled() {
        return fixedRate > 0;
    }

    /**
     * 判断是否为单次执行任务
     *
     * @return 是否为单次执行
     */
    public boolean isOneTimeTask() {
        return !isCronScheduled() && !isFixedDelayScheduled() && !isFixedRateScheduled();
    }
}
