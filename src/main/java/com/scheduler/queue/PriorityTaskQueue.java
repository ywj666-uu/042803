package com.scheduler.queue;

import com.scheduler.core.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 优先级任务队列
 * 基于优先级的阻塞队列实现
 */
public class PriorityTaskQueue implements TaskQueue {
    private static final Logger logger = LoggerFactory.getLogger(PriorityTaskQueue.class);

    /**
     * 默认队列容量
     */
    private static final int DEFAULT_CAPACITY = 1024;

    /**
     * 优先级阻塞队列
     */
    private final PriorityBlockingQueue<TaskWrapper> queue;

    /**
     * 任务ID到任务的映射，用于快速查找和删除
     */
    private final ConcurrentHashMap<String, TaskWrapper> taskMap;

    /**
     * 队列容量
     */
    private final int capacity;

    /**
     * 任务计数器（用于实现FIFO顺序，当优先级相同时）
     */
    private final AtomicLong sequenceNumber = new AtomicLong(0);

    /**
     * 默认构造函数
     */
    public PriorityTaskQueue() {
        this(DEFAULT_CAPACITY);
    }

    /**
     * 构造函数
     *
     * @param capacity 队列容量
     */
    public PriorityTaskQueue(int capacity) {
        this.capacity = capacity;
        this.queue = new PriorityBlockingQueue<>(capacity);
        this.taskMap = new ConcurrentHashMap<>();
    }

    @Override
    public boolean offer(Task<?> task) {
        if (task == null) {
            throw new NullPointerException("Task cannot be null");
        }

        String taskId = task.getTaskId();
        if (taskMap.containsKey(taskId)) {
            logger.warn("Task {} already exists in queue", taskId);
            return false;
        }

        TaskWrapper wrapper = new TaskWrapper(task, sequenceNumber.getAndIncrement());
        boolean success = queue.offer(wrapper);
        if (success) {
            taskMap.put(taskId, wrapper);
            logger.debug("Task {} added to queue", taskId);
        }
        return success;
    }

    @Override
    public boolean offer(Task<?> task, long timeout, TimeUnit unit) throws InterruptedException {
        // PriorityBlockingQueue 不支持带超时的 offer，因为它是无界的
        return offer(task);
    }

    @Override
    public void put(Task<?> task) throws InterruptedException {
        // PriorityBlockingQueue 是无界的，put 不会阻塞
        offer(task);
    }

    @Override
    public Task<?> poll() {
        TaskWrapper wrapper = queue.poll();
        if (wrapper != null) {
            taskMap.remove(wrapper.task.getTaskId());
            return wrapper.task;
        }
        return null;
    }

    @Override
    public Task<?> poll(long timeout, TimeUnit unit) throws InterruptedException {
        TaskWrapper wrapper = queue.poll(timeout, unit);
        if (wrapper != null) {
            taskMap.remove(wrapper.task.getTaskId());
            return wrapper.task;
        }
        return null;
    }

    @Override
    public Task<?> take() throws InterruptedException {
        TaskWrapper wrapper = queue.take();
        taskMap.remove(wrapper.task.getTaskId());
        return wrapper.task;
    }

    @Override
    public Task<?> peek() {
        TaskWrapper wrapper = queue.peek();
        return wrapper != null ? wrapper.task : null;
    }

    @Override
    public boolean isEmpty() {
        return queue.isEmpty();
    }

    @Override
    public int size() {
        return queue.size();
    }

    @Override
    public void clear() {
        queue.clear();
        taskMap.clear();
        logger.info("Task queue cleared");
    }

    @Override
    public boolean contains(String taskId) {
        return taskMap.containsKey(taskId);
    }

    @Override
    public boolean remove(String taskId) {
        TaskWrapper wrapper = taskMap.remove(taskId);
        if (wrapper != null) {
            boolean success = queue.remove(wrapper);
            if (success) {
                logger.debug("Task {} removed from queue", taskId);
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
        // PriorityBlockingQueue 是无界的，返回 Integer.MAX_VALUE
        return Integer.MAX_VALUE;
    }

    /**
     * 获取队列容量
     *
     * @return 队列容量
     */
    public int getCapacity() {
        return capacity;
    }

    /**
     * 任务包装类
     * 用于实现优先级比较和FIFO顺序
     */
    private static class TaskWrapper implements Comparable<TaskWrapper> {
        final Task<?> task;
        final long sequence;

        TaskWrapper(Task<?> task, long sequence) {
            this.task = task;
            this.sequence = sequence;
        }

        @Override
        public int compareTo(TaskWrapper other) {
            // 首先按优先级排序（优先级值越小，优先级越高）
            int priorityCompare = Integer.compare(
                task.getTaskConfig().getPriority(),
                other.task.getTaskConfig().getPriority()
            );
            if (priorityCompare != 0) {
                return priorityCompare;
            }
            // 优先级相同时，按插入顺序排序（FIFO）
            return Long.compare(sequence, other.sequence);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TaskWrapper that = (TaskWrapper) o;
            return task.getTaskId().equals(that.task.getTaskId());
        }

        @Override
        public int hashCode() {
            return task.getTaskId().hashCode();
        }
    }
}
