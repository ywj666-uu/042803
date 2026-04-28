package com.scheduler.monitor;

import com.scheduler.core.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 任务状态管理器
 * 负责管理任务的状态变化和执行历史记录
 */
public class TaskStateManager {
    private static final Logger logger = LoggerFactory.getLogger(TaskStateManager.class);

    /**
     * 默认历史记录保留数量
     */
    private static final int DEFAULT_HISTORY_LIMIT = 100;

    /**
     * 任务状态变化监听器列表
     */
    private final List<TaskStatusListener> listeners;

    /**
     * 任务执行历史记录（按任务ID分组）
     */
    private final ConcurrentMap<String, Queue<TaskExecutionHistory>> taskHistories;

    /**
     * 任务信息快照
     */
    private final ConcurrentMap<String, TaskSnapshot> taskSnapshots;

    /**
     * 历史记录保留数量限制
     */
    private final int historyLimit;

    /**
     * 读写锁
     */
    private final ReadWriteLock lock;

    /**
     * 构造函数
     */
    public TaskStateManager() {
        this(DEFAULT_HISTORY_LIMIT);
    }

    /**
     * 构造函数
     *
     * @param historyLimit 历史记录保留数量
     */
    public TaskStateManager(int historyLimit) {
        this.historyLimit = historyLimit;
        this.listeners = new ArrayList<>();
        this.taskHistories = new ConcurrentHashMap<>();
        this.taskSnapshots = new ConcurrentHashMap<>();
        this.lock = new ReentrantReadWriteLock();
    }

    /**
     * 添加状态变化监听器
     *
     * @param listener 监听器
     */
    public void addStatusListener(TaskStatusListener listener) {
        if (listener != null) {
            lock.writeLock().lock();
            try {
                listeners.add(listener);
            } finally {
                lock.writeLock().unlock();
            }
        }
    }

    /**
     * 移除状态变化监听器
     *
     * @param listener 监听器
     */
    public void removeStatusListener(TaskStatusListener listener) {
        if (listener != null) {
            lock.writeLock().lock();
            try {
                listeners.remove(listener);
            } finally {
                lock.writeLock().unlock();
            }
        }
    }

    /**
     * 更新任务状态
     *
     * @param task       任务
     * @param newStatus  新状态
     * @param oldStatus  旧状态
     */
    public void updateStatus(Task<?> task, TaskStatus newStatus, TaskStatus oldStatus) {
        if (task == null || newStatus == null) {
            return;
        }

        String taskId = task.getTaskId();
        
        // 更新快照
        TaskSnapshot snapshot = new TaskSnapshot(task, System.currentTimeMillis());
        taskSnapshots.put(taskId, snapshot);

        // 通知监听器
        notifyStatusChange(task, newStatus, oldStatus);

        logger.debug("Task {} status changed: {} -> {}", taskId, oldStatus, newStatus);
    }

    /**
     * 记录任务执行结果
     *
     * @param task   任务
     * @param result 执行结果
     */
    public void recordExecutionResult(Task<?> task, TaskResult<?> result) {
        if (task == null || result == null) {
            return;
        }

        String taskId = task.getTaskId();
        
        // 创建执行历史记录
        TaskExecutionHistory history = new TaskExecutionHistory(
                taskId,
                task.getTaskName(),
                result
        );

        // 添加到历史记录
        Queue<TaskExecutionHistory> histories = taskHistories.computeIfAbsent(
                taskId,
                k -> new ConcurrentLinkedQueue<>()
        );

        histories.offer(history);

        // 限制历史记录数量
        while (histories.size() > historyLimit) {
            histories.poll();
        }

        // 更新快照
        TaskSnapshot snapshot = new TaskSnapshot(task, System.currentTimeMillis());
        snapshot.setLastExecutionHistory(history);
        taskSnapshots.put(taskId, snapshot);

        // 通知监听器
        notifyExecutionComplete(task, result);

        logger.info("Task {} execution recorded: status={}, time={}ms", 
                taskId, result.getStatus(), result.getExecutionTime());
    }

    /**
     * 通知状态变化
     */
    private void notifyStatusChange(Task<?> task, TaskStatus newStatus, TaskStatus oldStatus) {
        lock.readLock().lock();
        try {
            for (TaskStatusListener listener : listeners) {
                try {
                    listener.onStatusChange(task, newStatus, oldStatus);
                } catch (Exception e) {
                    logger.error("Error notifying listener for status change", e);
                }
            }
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * 通知执行完成
     */
    private void notifyExecutionComplete(Task<?> task, TaskResult<?> result) {
        lock.readLock().lock();
        try {
            for (TaskStatusListener listener : listeners) {
                try {
                    listener.onExecutionComplete(task, result);
                } catch (Exception e) {
                    logger.error("Error notifying listener for execution complete", e);
                }
            }
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * 获取任务快照
     *
     * @param taskId 任务ID
     * @return 任务快照，如果不存在则返回null
     */
    public TaskSnapshot getTaskSnapshot(String taskId) {
        return taskSnapshots.get(taskId);
    }

    /**
     * 获取任务执行历史
     *
     * @param taskId 任务ID
     * @return 执行历史列表
     */
    public List<TaskExecutionHistory> getTaskHistory(String taskId) {
        Queue<TaskExecutionHistory> histories = taskHistories.get(taskId);
        if (histories == null) {
            return Collections.emptyList();
        }
        return new ArrayList<>(histories);
    }

    /**
     * 获取最近的执行历史
     *
     * @param taskId 任务ID
     * @return 最近的执行历史，如果没有则返回null
     */
    public TaskExecutionHistory getLastExecutionHistory(String taskId) {
        Queue<TaskExecutionHistory> histories = taskHistories.get(taskId);
        if (histories == null || histories.isEmpty()) {
            return null;
        }
        
        List<TaskExecutionHistory> list = new ArrayList<>(histories);
        return list.get(list.size() - 1);
    }

    /**
     * 获取所有任务快照
     *
     * @return 所有任务快照
     */
    public Collection<TaskSnapshot> getAllTaskSnapshots() {
        return new ArrayList<>(taskSnapshots.values());
    }

    /**
     * 获取指定状态的任务快照
     *
     * @param status 任务状态
     * @return 任务快照列表
     */
    public List<TaskSnapshot> getTasksByStatus(TaskStatus status) {
        List<TaskSnapshot> result = new ArrayList<>();
        for (TaskSnapshot snapshot : taskSnapshots.values()) {
            if (snapshot.getStatus() == status) {
                result.add(snapshot);
            }
        }
        return result;
    }

    /**
     * 移除任务相关的所有记录
     *
     * @param taskId 任务ID
     */
    public void removeTask(String taskId) {
        taskHistories.remove(taskId);
        taskSnapshots.remove(taskId);
        logger.debug("Removed all records for task: {}", taskId);
    }

    /**
     * 清除所有记录
     */
    public void clear() {
        taskHistories.clear();
        taskSnapshots.clear();
        logger.info("Cleared all task records");
    }

    /**
     * 获取统计信息
     *
     * @return 统计信息
     */
    public TaskStatistics getStatistics() {
        int totalTasks = taskSnapshots.size();
        int running = 0;
        int success = 0;
        int failed = 0;
        int pending = 0;
        int cancelled = 0;

        for (TaskSnapshot snapshot : taskSnapshots.values()) {
            TaskStatus status = snapshot.getStatus();
            switch (status) {
                case RUNNING:
                    running++;
                    break;
                case SUCCESS:
                    success++;
                    break;
                case FAILED:
                case TIMEOUT:
                    failed++;
                    break;
                case PENDING:
                case SCHEDULED:
                    pending++;
                    break;
                case CANCELLED:
                    cancelled++;
                    break;
                default:
                    break;
            }
        }

        return new TaskStatistics(totalTasks, running, success, failed, pending, cancelled);
    }

    /**
     * 任务状态变化监听器接口
     */
    public interface TaskStatusListener {
        /**
         * 任务状态变化时触发
         *
         * @param task      任务
         * @param newStatus 新状态
         * @param oldStatus 旧状态
         */
        void onStatusChange(Task<?> task, TaskStatus newStatus, TaskStatus oldStatus);

        /**
         * 任务执行完成时触发
         *
         * @param task   任务
         * @param result 执行结果
         */
        void onExecutionComplete(Task<?> task, TaskResult<?> result);
    }

    /**
     * 任务快照类
     * 记录任务的当前状态
     */
    public static class TaskSnapshot implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String taskId;
        private final String taskName;
        private final String description;
        private final TaskStatus status;
        private final TaskConfig config;
        private final long snapshotTime;
        private TaskExecutionHistory lastExecutionHistory;

        public TaskSnapshot(Task<?> task, long snapshotTime) {
            this.taskId = task.getTaskId();
            this.taskName = task.getTaskName();
            this.description = task.getDescription();
            this.status = task.getStatus();
            this.config = task.getTaskConfig();
            this.snapshotTime = snapshotTime;
        }

        public String getTaskId() {
            return taskId;
        }

        public String getTaskName() {
            return taskName;
        }

        public String getDescription() {
            return description;
        }

        public TaskStatus getStatus() {
            return status;
        }

        public TaskConfig getConfig() {
            return config;
        }

        public long getSnapshotTime() {
            return snapshotTime;
        }

        public TaskExecutionHistory getLastExecutionHistory() {
            return lastExecutionHistory;
        }

        public void setLastExecutionHistory(TaskExecutionHistory lastExecutionHistory) {
            this.lastExecutionHistory = lastExecutionHistory;
        }
    }

    /**
     * 任务统计信息
     */
    public static class TaskStatistics implements Serializable {
        private static final long serialVersionUID = 1L;

        private final int totalTasks;
        private final int running;
        private final int success;
        private final int failed;
        private final int pending;
        private final int cancelled;

        public TaskStatistics(int totalTasks, int running, int success, 
                               int failed, int pending, int cancelled) {
            this.totalTasks = totalTasks;
            this.running = running;
            this.success = success;
            this.failed = failed;
            this.pending = pending;
            this.cancelled = cancelled;
        }

        public int getTotalTasks() {
            return totalTasks;
        }

        public int getRunning() {
            return running;
        }

        public int getSuccess() {
            return success;
        }

        public int getFailed() {
            return failed;
        }

        public int getPending() {
            return pending;
        }

        public int getCancelled() {
            return cancelled;
        }

        @Override
        public String toString() {
            return "TaskStatistics{" +
                    "totalTasks=" + totalTasks +
                    ", running=" + running +
                    ", success=" + success +
                    ", failed=" + failed +
                    ", pending=" + pending +
                    ", cancelled=" + cancelled +
                    '}';
        }
    }
}
