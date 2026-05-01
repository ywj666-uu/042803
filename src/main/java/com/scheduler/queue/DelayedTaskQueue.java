package com.scheduler.queue;

import com.scheduler.core.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;

/**
 * 延迟任务队列
 * 基于延迟队列实现，用于定时任务调度
 */
public class DelayedTaskQueue implements TaskQueue {
    private static final Logger logger = LoggerFactory.getLogger(DelayedTaskQueue.class);

    /**
     * 延迟队列
     */
    private final DelayQueue<DelayedTaskWrapper> delayQueue;

    /**
     * 任务ID到任务的映射
     */
    private final ConcurrentHashMap<String, DelayedTaskWrapper> taskMap;

    /**
     * 默认构造函数
     */
    public DelayedTaskQueue() {
        this.delayQueue = new DelayQueue<>();
        this.taskMap = new ConcurrentHashMap<>();
    }

    /**
     * 添加延迟任务
     *
     * @param task       任务
     * @param delayTime  延迟时间
     * @param unit       时间单位
     * @return 是否添加成功
     */
    public boolean offer(Task<?> task, long delayTime, TimeUnit unit) {
        return offer(task, System.currentTimeMillis() + unit.toMillis(delayTime));
    }

    /**
     * 添加延迟任务
     *
     * @param task        任务
     * @param executeTime 执行时间戳
     * @return 是否添加成功
     */
    public boolean offer(Task<?> task, long executeTime) {
        if (task == null) {
            throw new NullPointerException("Task cannot be null");
        }

        String taskId = task.getTaskId();
        if (taskMap.containsKey(taskId)) {
            logger.warn("Task {} already exists in delayed queue", taskId);
            return false;
        }

        DelayedTaskWrapper wrapper = new DelayedTaskWrapper(task, executeTime);
        boolean success = delayQueue.offer(wrapper);
        if (success) {
            taskMap.put(taskId, wrapper);
            logger.debug("Task {} added to delayed queue, will execute at {}", 
                    taskId, new Date(executeTime));
        }
        return success;
    }

    /**
     * 重新调度任务（更新执行时间）
     *
     * @param taskId      任务ID
     * @param executeTime 新的执行时间戳
     * @return 是否成功
     */
    public boolean reschedule(String taskId, long executeTime) {
        DelayedTaskWrapper wrapper = taskMap.get(taskId);
        if (wrapper == null) {
            return false;
        }

        // 从延迟队列中移除旧的包装器
        delayQueue.remove(wrapper);

        // 创建新的包装器并添加到队列
        DelayedTaskWrapper newWrapper = new DelayedTaskWrapper(wrapper.task, executeTime);
        boolean success = delayQueue.offer(newWrapper);
        if (success) {
            taskMap.put(taskId, newWrapper);
            logger.debug("Task {} rescheduled to execute at {}", taskId, new Date(executeTime));
        }
        return success;
    }

    /**
     * 获取任务的下一次执行时间
     *
     * @param taskId 任务ID
     * @return 执行时间戳，如果任务不存在则返回-1
     */
    public long getNextExecuteTime(String taskId) {
        DelayedTaskWrapper wrapper = taskMap.get(taskId);
        if (wrapper != null) {
            return wrapper.executeTime;
        }
        return -1;
    }

    @Override
    public boolean offer(Task<?> task) {
        // 默认立即执行（延迟0）
        return offer(task, 0, TimeUnit.MILLISECONDS);
    }

    @Override
    public boolean offer(Task<?> task, long timeout, TimeUnit unit) throws InterruptedException {
        // DelayQueue 不支持带超时的 offer
        return offer(task);
    }

    @Override
    public void put(Task<?> task) throws InterruptedException {
        offer(task);
    }

    @Override
    public Task<?> poll() {
        DelayedTaskWrapper wrapper = delayQueue.poll();
        if (wrapper != null) {
            taskMap.remove(wrapper.task.getTaskId());
            return wrapper.task;
        }
        return null;
    }

    @Override
    public Task<?> poll(long timeout, TimeUnit unit) throws InterruptedException {
        DelayedTaskWrapper wrapper = delayQueue.poll(timeout, unit);
        if (wrapper != null) {
            taskMap.remove(wrapper.task.getTaskId());
            return wrapper.task;
        }
        return null;
    }

    @Override
    public Task<?> take() throws InterruptedException {
        DelayedTaskWrapper wrapper = delayQueue.take();
        taskMap.remove(wrapper.task.getTaskId());
        return wrapper.task;
    }

    @Override
    public Task<?> peek() {
        DelayedTaskWrapper wrapper = delayQueue.peek();
        return wrapper != null ? wrapper.task : null;
    }

    @Override
    public boolean isEmpty() {
        return delayQueue.isEmpty();
    }

    @Override
    public int size() {
        return delayQueue.size();
    }

    @Override
    public void clear() {
        delayQueue.clear();
        taskMap.clear();
        logger.info("Delayed task queue cleared");
    }

    @Override
    public boolean contains(String taskId) {
        return taskMap.containsKey(taskId);
    }

    @Override
    public boolean remove(String taskId) {
        DelayedTaskWrapper wrapper = taskMap.remove(taskId);
        if (wrapper != null) {
            boolean success = delayQueue.remove(wrapper);
            if (success) {
                logger.debug("Task {} removed from delayed queue", taskId);
            }
            return success;
        }
        return false;
    }

    @Override
    public Collection<String> getTaskIds() {
        return new ArrayList<>(taskMap.keySet());
    }

    @Override
    public int remainingCapacity() {
        return Integer.MAX_VALUE;
    }

    /**
     * 延迟任务包装器
     */
    private static class DelayedTaskWrapper implements Delayed {
        final Task<?> task;
        final long executeTime;

        DelayedTaskWrapper(Task<?> task, long executeTime) {
            this.task = task;
            this.executeTime = executeTime;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            long delay = executeTime - System.currentTimeMillis();
            return unit.convert(delay, TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(Delayed other) {
            if (this == other) {
                return 0;
            }
            long diff = getDelay(TimeUnit.MILLISECONDS) - other.getDelay(TimeUnit.MILLISECONDS);
            return (diff == 0) ? 0 : ((diff < 0) ? -1 : 1);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            DelayedTaskWrapper that = (DelayedTaskWrapper) o;
            return task.getTaskId().equals(that.task.getTaskId());
        }

        @Override
        public int hashCode() {
            return task.getTaskId().hashCode();
        }
    }
}
