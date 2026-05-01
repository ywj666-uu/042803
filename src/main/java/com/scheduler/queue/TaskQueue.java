package com.scheduler.queue;

import com.scheduler.core.Task;

import java.util.Collection;
import java.util.concurrent.TimeUnit;

/**
 * 任务队列接口
 * 定义任务队列的基本操作
 */
public interface TaskQueue {

    /**
     * 添加任务到队列
     *
     * @param task 要添加的任务
     * @return 是否添加成功
     */
    boolean offer(Task<?> task);

    /**
     * 添加任务到队列（带超时）
     *
     * @param task    要添加的任务
     * @param timeout 超时时间
     * @param unit    时间单位
     * @return 是否添加成功
     * @throws InterruptedException 如果线程被中断
     */
    boolean offer(Task<?> task, long timeout, TimeUnit unit) throws InterruptedException;

    /**
     * 添加任务到队列（阻塞）
     *
     * @param task 要添加的任务
     * @throws InterruptedException 如果线程被中断
     */
    void put(Task<?> task) throws InterruptedException;

    /**
     * 从队列中获取并移除任务
     *
     * @return 任务，如果队列为空则返回null
     */
    Task<?> poll();

    /**
     * 从队列中获取并移除任务（带超时）
     *
     * @param timeout 超时时间
     * @param unit    时间单位
     * @return 任务
     * @throws InterruptedException 如果线程被中断
     */
    Task<?> poll(long timeout, TimeUnit unit) throws InterruptedException;

    /**
     * 从队列中获取并移除任务（阻塞）
     *
     * @return 任务
     * @throws InterruptedException 如果线程被中断
     */
    Task<?> take() throws InterruptedException;

    /**
     * 获取但不移除队列头部的任务
     *
     * @return 任务，如果队列为空则返回null
     */
    Task<?> peek();

    /**
     * 检查队列是否为空
     *
     * @return 是否为空
     */
    boolean isEmpty();

    /**
     * 获取队列大小
     *
     * @return 队列中任务的数量
     */
    int size();

    /**
     * 清空队列
     */
    void clear();

    /**
     * 判断队列是否包含指定任务
     *
     * @param taskId 任务ID
     * @return 是否包含
     */
    boolean contains(String taskId);

    /**
     * 从队列中移除指定任务
     *
     * @param taskId 任务ID
     * @return 是否移除成功
     */
    boolean remove(String taskId);

    /**
     * 获取队列中所有任务的ID
     *
     * @return 任务ID集合
     */
    Collection<String> getTaskIds();

    /**
     * 获取队列的剩余容量
     *
     * @return 剩余容量，如果是无界队列则返回Integer.MAX_VALUE
     */
    int remainingCapacity();
}
