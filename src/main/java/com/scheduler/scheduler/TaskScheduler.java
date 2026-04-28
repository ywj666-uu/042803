package com.scheduler.scheduler;

import com.scheduler.core.Task;
import com.scheduler.core.TaskConfig;
import com.scheduler.core.TaskStatus;

import java.util.Collection;
import java.util.concurrent.ScheduledFuture;

/**
 * 任务调度器接口
 * 定义任务调度的核心操作
 */
public interface TaskScheduler {

    /**
     * 提交任务并立即执行
     *
     * @param task 要执行的任务
     * @param <V>  任务结果类型
     * @return 任务执行的Future对象
     */
    <V> ScheduledFuture<V> submit(Task<V> task);

    /**
     * 提交延迟任务
     *
     * @param task  要执行的任务
     * @param delay 延迟时间
     * @param <V>   任务结果类型
     * @return 任务执行的Future对象
     */
    <V> ScheduledFuture<V> schedule(Task<V> task, long delay, java.util.concurrent.TimeUnit unit);

    /**
     * 提交固定延迟任务
     * 上一次执行完成后延迟固定时间再执行下一次
     *
     * @param task         要执行的任务
     * @param initialDelay 初始延迟
     * @param delay        固定延迟
     * @param unit         时间单位
     * @param <V>          任务结果类型
     * @return 任务执行的Future对象
     */
    <V> ScheduledFuture<V> scheduleWithFixedDelay(Task<V> task, long initialDelay, long delay, 
                                                    java.util.concurrent.TimeUnit unit);

    /**
     * 提交固定频率任务
     * 以固定的频率执行任务，不管上一次执行是否完成
     *
     * @param task         要执行的任务
     * @param initialDelay 初始延迟
     * @param period       执行周期
     * @param unit         时间单位
     * @param <V>          任务结果类型
     * @return 任务执行的Future对象
     */
    <V> ScheduledFuture<V> scheduleAtFixedRate(Task<V> task, long initialDelay, long period, 
                                                 java.util.concurrent.TimeUnit unit);

    /**
     * 使用Cron表达式调度任务
     *
     * @param task           要执行的任务
     * @param cronExpression Cron表达式
     * @param <V>            任务结果类型
     * @return 任务执行的Future对象
     */
    <V> ScheduledFuture<V> scheduleWithCron(Task<V> task, String cronExpression);

    /**
     * 根据任务配置调度任务
     *
     * @param task 要执行的任务（包含配置）
     * @param <V>  任务结果类型
     * @return 任务执行的Future对象
     */
    <V> ScheduledFuture<V> schedule(Task<V> task);

    /**
     * 取消任务
     *
     * @param taskId      任务ID
     * @param mayInterruptIfRunning 是否中断正在运行的任务
     * @return 是否取消成功
     */
    boolean cancel(String taskId, boolean mayInterruptIfRunning);

    /**
     * 暂停任务
     *
     * @param taskId 任务ID
     * @return 是否暂停成功
     */
    boolean pause(String taskId);

    /**
     * 恢复任务
     *
     * @param taskId 任务ID
     * @return 是否恢复成功
     */
    boolean resume(String taskId);

    /**
     * 获取任务状态
     *
     * @param taskId 任务ID
     * @return 任务状态，如果任务不存在则返回null
     */
    TaskStatus getTaskStatus(String taskId);

    /**
     * 获取所有已调度的任务ID
     *
     * @return 任务ID集合
     */
    Collection<String> getScheduledTaskIds();

    /**
     * 检查任务是否存在
     *
     * @param taskId 任务ID
     * @return 是否存在
     */
    boolean exists(String taskId);

    /**
     * 启动调度器
     */
    void start();

    /**
     * 停止调度器
     */
    void shutdown();

    /**
     * 立即停止调度器
     */
    void shutdownNow();

    /**
     * 检查调度器是否已启动
     *
     * @return 是否已启动
     */
    boolean isStarted();

    /**
     * 检查调度器是否已停止
     *
     * @return 是否已停止
     */
    boolean isShutdown();
}
