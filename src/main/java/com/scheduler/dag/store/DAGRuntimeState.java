package com.scheduler.dag.store;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * DAG运行时状态
 * 
 * <p>表示DAG的运行时状态，包含执行过程中的动态数据。</p>
 * <p>此部分频繁变化，适合持久化到Redis等高性能存储。</p>
 * 
 * <h3>设计原则：</h3>
 * <ul>
 *   <li>与DAG定义完全分离</li>
 *   <li>支持增量更新</li>
 *   <li>可序列化，支持持久化</li>
 *   <li>包含执行快照</li>
 * </ul>
 */
public class DAGRuntimeState implements Serializable {
    private static final long serialVersionUID = 1L;

    /** 执行实例ID（每次执行都有唯一ID） */
    private final String executionId;

    /** 关联的DAG定义ID */
    private final String dagId;

    /** 执行状态 */
    private volatile ExecutionStatus status;

    /** 开始时间 */
    private volatile long startTime;

    /** 结束时间 */
    private volatile long endTime;

    /** 节点运行时状态映射 */
    private final Map<String, NodeRuntimeState> nodeStates = new ConcurrentHashMap<>();

    /** 当前入度表（执行过程中动态变化） */
    private final Map<String, Integer> currentInDegrees = new ConcurrentHashMap<>();

    /** 已完成的节点集合 */
    private final Set<String> completedNodes = ConcurrentHashMap.newKeySet();

    /** 失败的节点集合 */
    private final Set<String> failedNodes = ConcurrentHashMap.newKeySet();

    /** 被跳过的节点集合 */
    private final Set<String> skippedNodes = ConcurrentHashMap.newKeySet();

    /** 取消标记 */
    private volatile boolean cancelled = false;

    /** 失败策略 */
    private volatile FailureStrategy failureStrategy = FailureStrategy.SKIP_DEPENDENTS;

    /** 执行上下文 */
    private final Map<String, Object> context = new ConcurrentHashMap<>();

    /** 节点结果 */
    private final Map<String, Object> nodeResults = new ConcurrentHashMap<>();

    /** 全局错误 */
    private volatile Throwable globalError;

    /** 创建时间 */
    private final long createdAt;

    /**
     * 执行状态
     */
    public enum ExecutionStatus {
        CREATED,
        READY,
        RUNNING,
        SUCCEEDED,
        FAILED,
        CANCELLED
    }

    /**
     * 失败策略
     */
    public enum FailureStrategy {
        SKIP_DEPENDENTS,
        CONTINUE,
        CANCEL_ALL
    }

    /**
     * 构造函数
     */
    public DAGRuntimeState(String executionId, String dagId) {
        this.executionId = Objects.requireNonNull(executionId);
        this.dagId = Objects.requireNonNull(dagId);
        this.status = ExecutionStatus.CREATED;
        this.createdAt = System.currentTimeMillis();
    }

    /**
     * 从DAG定义初始化运行时状态
     */
    public static DAGRuntimeState fromDefinition(DAGDefinition definition, String executionId) {
        DAGRuntimeState state = new DAGRuntimeState(executionId, definition.getDagId());
        
        // 初始化入度表
        Map<String, Integer> inDegrees = definition.calculateInDegrees();
        state.currentInDegrees.putAll(inDegrees);

        // 初始化节点状态
        for (String nodeId : definition.getNodeIds()) {
            NodeRuntimeState nodeState = new NodeRuntimeState(nodeId);
            state.nodeStates.put(nodeId, nodeState);
        }

        return state;
    }

    // ==================== 状态管理 ====================

    public void markReady() {
        this.status = ExecutionStatus.READY;
    }

    public void markRunning() {
        this.status = ExecutionStatus.RUNNING;
        this.startTime = System.currentTimeMillis();
    }

    public void markSucceeded() {
        this.status = ExecutionStatus.SUCCEEDED;
        this.endTime = System.currentTimeMillis();
    }

    public void markFailed(Throwable error) {
        this.status = ExecutionStatus.FAILED;
        this.endTime = System.currentTimeMillis();
        this.globalError = error;
    }

    public void markCancelled() {
        this.status = ExecutionStatus.CANCELLED;
        this.cancelled = true;
        this.endTime = System.currentTimeMillis();
    }

    public boolean isTerminal() {
        return status == ExecutionStatus.SUCCEEDED 
            || status == ExecutionStatus.FAILED 
            || status == ExecutionStatus.CANCELLED;
    }

    // ==================== 节点状态管理 ====================

    /**
     * 获取或创建节点运行时状态
     */
    public NodeRuntimeState getOrCreateNodeState(String nodeId) {
        return nodeStates.computeIfAbsent(nodeId, k -> new NodeRuntimeState(nodeId));
    }

    /**
     * 获取节点运行时状态
     */
    public NodeRuntimeState getNodeState(String nodeId) {
        return nodeStates.get(nodeId);
    }

    /**
     * 更新节点状态为就绪
     */
    public void markNodeReady(String nodeId) {
        NodeRuntimeState state = getOrCreateNodeState(nodeId);
        state.setStatus(NodeRuntimeState.NodeStatus.READY);
    }

    /**
     * 更新节点状态为运行中
     */
    public void markNodeRunning(String nodeId) {
        NodeRuntimeState state = getOrCreateNodeState(nodeId);
        state.setStatus(NodeRuntimeState.NodeStatus.RUNNING);
        state.setStartTime(System.currentTimeMillis());
    }

    /**
     * 更新节点状态为成功
     */
    public void markNodeSucceeded(String nodeId, Object result) {
        NodeRuntimeState state = getOrCreateNodeState(nodeId);
        state.setStatus(NodeRuntimeState.NodeStatus.SUCCEEDED);
        state.setEndTime(System.currentTimeMillis());
        state.setResult(result);
        completedNodes.add(nodeId);
        if (result != null) {
            nodeResults.put(nodeId, result);
        }
    }

    /**
     * 更新节点状态为失败
     */
    public void markNodeFailed(String nodeId, Throwable error) {
        NodeRuntimeState state = getOrCreateNodeState(nodeId);
        state.setStatus(NodeRuntimeState.NodeStatus.FAILED);
        state.setEndTime(System.currentTimeMillis());
        state.setError(error);
        failedNodes.add(nodeId);
    }

    /**
     * 更新节点状态为跳过
     */
    public void markNodeSkipped(String nodeId, String reason) {
        NodeRuntimeState state = getOrCreateNodeState(nodeId);
        state.setStatus(NodeRuntimeState.NodeStatus.SKIPPED);
        state.setEndTime(System.currentTimeMillis());
        state.setAttribute("skipReason", reason);
        skippedNodes.add(nodeId);
    }

    /**
     * 更新节点状态为取消
     */
    public void markNodeCancelled(String nodeId) {
        NodeRuntimeState state = getOrCreateNodeState(nodeId);
        state.setStatus(NodeRuntimeState.NodeStatus.CANCELLED);
        state.setEndTime(System.currentTimeMillis());
    }

    // ==================== 入度管理 ====================

    /**
     * 减少节点入度
     *
     * @return 减少后的入度值
     */
    public int decrementInDegree(String nodeId) {
        return currentInDegrees.merge(nodeId, 0, (old, value) -> Math.max(0, old - 1));
    }

    /**
     * 获取节点当前入度
     */
    public int getInDegree(String nodeId) {
        return currentInDegrees.getOrDefault(nodeId, 0);
    }

    /**
     * 检查节点入度是否为0
     */
    public boolean isInDegreeZero(String nodeId) {
        return getInDegree(nodeId) == 0;
    }

    // ==================== 完成度检查 ====================

    /**
     * 检查所有节点是否都已完成
     */
    public boolean areAllNodesCompleted() {
        return completedNodes.size() + failedNodes.size() + skippedNodes.size() >= nodeStates.size();
    }

    /**
     * 检查所有节点是否都成功
     */
    public boolean areAllNodesSucceeded() {
        return completedNodes.size() == nodeStates.size() && failedNodes.isEmpty();
    }

    /**
     * 检查是否有失败的节点
     */
    public boolean hasFailedNodes() {
        return !failedNodes.isEmpty();
    }

    // ==================== Getter ====================

    public String getExecutionId() { return executionId; }
    public String getDagId() { return dagId; }
    public ExecutionStatus getStatus() { return status; }
    public void setStatus(ExecutionStatus status) { this.status = status; }
    public long getStartTime() { return startTime; }
    public long getEndTime() { return endTime; }
    public boolean isCancelled() { return cancelled; }
    public void setCancelled(boolean cancelled) { this.cancelled = cancelled; }
    public FailureStrategy getFailureStrategy() { return failureStrategy; }
    public void setFailureStrategy(FailureStrategy strategy) { this.failureStrategy = strategy; }
    public Throwable getGlobalError() { return globalError; }
    public long getCreatedAt() { return createdAt; }

    /**
     * 获取持续时间（毫秒）
     */
    public long getDurationMillis() {
        if (startTime == 0) return 0;
        if (endTime == 0) return System.currentTimeMillis() - startTime;
        return endTime - startTime;
    }

    /**
     * 获取所有节点状态
     */
    public Map<String, NodeRuntimeState> getNodeStates() {
        return new HashMap<>(nodeStates);
    }

    /**
     * 获取当前入度表
     */
    public Map<String, Integer> getCurrentInDegrees() {
        return new HashMap<>(currentInDegrees);
    }

    /**
     * 获取已完成节点
     */
    public Set<String> getCompletedNodes() {
        return new HashSet<>(completedNodes);
    }

    /**
     * 获取失败节点
     */
    public Set<String> getFailedNodes() {
        return new HashSet<>(failedNodes);
    }

    /**
     * 获取跳过节点
     */
    public Set<String> getSkippedNodes() {
        return new HashSet<>(skippedNodes);
    }

    /**
     * 获取节点结果
     */
    public Map<String, Object> getNodeResults() {
        return new HashMap<>(nodeResults);
    }

    /**
     * 设置节点结果
     */
    public void setNodeResult(String nodeId, Object result) {
        if (result != null) {
            nodeResults.put(nodeId, result);
        }
    }

    /**
     * 获取执行上下文
     */
    public Map<String, Object> getContext() {
        return context;
    }

    /**
     * 设置执行上下文
     */
    public void setContext(String key, Object value) {
        if (key != null) {
            if (value != null) {
                context.put(key, value);
            } else {
                context.remove(key);
            }
        }
    }

    /**
     * 获取执行上下文
     */
    @SuppressWarnings("unchecked")
    public <T> T getContext(String key) {
        return (T) context.get(key);
    }

    // ==================== 统计 ====================

    /**
     * 获取执行统计
     */
    public ExecutionStats getStats() {
        int pending = 0, ready = 0, running = 0;
        int succeeded = 0, failed = 0, skipped = 0, cancelled = 0;

        for (NodeRuntimeState state : nodeStates.values()) {
            switch (state.getStatus()) {
                case PENDING:
                    pending++;
                    break;
                case READY:
                    ready++;
                    break;
                case RUNNING:
                    running++;
                    break;
                case SUCCEEDED:
                    succeeded++;
                    break;
                case FAILED:
                    failed++;
                    break;
                case SKIPPED:
                    skipped++;
                    break;
                case CANCELLED:
                    cancelled++;
                    break;
            }
        }

        return new ExecutionStats(
            executionId, dagId, status,
            nodeStates.size(), pending, ready, running,
            succeeded, failed, skipped, cancelled,
            getDurationMillis()
        );
    }

    // ==================== 节点运行时状态内部类 ====================

    /**
     * 节点运行时状态
     */
    public static class NodeRuntimeState implements Serializable {
        private static final long serialVersionUID = 1L;

        /** 节点ID */
        private final String nodeId;

        /** 节点状态 */
        private volatile NodeStatus status;

        /** 开始时间 */
        private volatile long startTime;

        /** 结束时间 */
        private volatile long endTime;

        /** 重试次数 */
        private volatile int retryCount;

        /** 执行结果 */
        private volatile Object result;

        /** 执行错误 */
        private volatile Throwable error;

        /** 属性 */
        private final Map<String, Object> attributes = new ConcurrentHashMap<>();

        /**
         * 节点状态
         */
        public enum NodeStatus {
            PENDING,
            READY,
            RUNNING,
            SUCCEEDED,
            FAILED,
            SKIPPED,
            CANCELLED
        }

        public NodeRuntimeState(String nodeId) {
            this.nodeId = Objects.requireNonNull(nodeId);
            this.status = NodeStatus.PENDING;
        }

        // ==================== Getter/Setter ====================

        public String getNodeId() { return nodeId; }
        public NodeStatus getStatus() { return status; }
        public void setStatus(NodeStatus status) { this.status = status; }
        public long getStartTime() { return startTime; }
        public void setStartTime(long startTime) { this.startTime = startTime; }
        public long getEndTime() { return endTime; }
        public void setEndTime(long endTime) { this.endTime = endTime; }
        public int getRetryCount() { return retryCount; }
        public void setRetryCount(int retryCount) { this.retryCount = retryCount; }
        public void incrementRetryCount() { this.retryCount++; }
        public Object getResult() { return result; }
        public void setResult(Object result) { this.result = result; }
        public Throwable getError() { return error; }
        public void setError(Throwable error) { this.error = error; }

        /**
         * 获取持续时间
         */
        public long getDurationMillis() {
            if (startTime == 0) return 0;
            if (endTime == 0) return System.currentTimeMillis() - startTime;
            return endTime - startTime;
        }

        /**
         * 是否为结束状态
         */
        public boolean isTerminal() {
            return status == NodeStatus.SUCCEEDED
                || status == NodeStatus.FAILED
                || status == NodeStatus.SKIPPED
                || status == NodeStatus.CANCELLED;
        }

        // ==================== 属性管理 ====================

        public void setAttribute(String key, Object value) {
            if (key != null) {
                if (value != null) {
                    attributes.put(key, value);
                } else {
                    attributes.remove(key);
                }
            }
        }

        @SuppressWarnings("unchecked")
        public <T> T getAttribute(String key) {
            return (T) attributes.get(key);
        }

        public Map<String, Object> getAttributes() {
            return new HashMap<>(attributes);
        }

        @Override
        public String toString() {
            return "NodeRuntimeState{" +
                    "nodeId='" + nodeId + '\'' +
                    ", status=" + status +
                    ", retryCount=" + retryCount +
                    '}';
        }
    }

    // ==================== 执行统计内部类 ====================

    /**
     * 执行统计
     */
    public static class ExecutionStats {
        private final String executionId;
        private final String dagId;
        private final ExecutionStatus status;
        private final int totalNodes;
        private final int pending;
        private final int ready;
        private final int running;
        private final int succeeded;
        private final int failed;
        private final int skipped;
        private final int cancelled;
        private final long durationMs;

        public ExecutionStats(String executionId, String dagId, ExecutionStatus status,
                              int totalNodes, int pending, int ready, int running,
                              int succeeded, int failed, int skipped, int cancelled,
                              long durationMs) {
            this.executionId = executionId;
            this.dagId = dagId;
            this.status = status;
            this.totalNodes = totalNodes;
            this.pending = pending;
            this.ready = ready;
            this.running = running;
            this.succeeded = succeeded;
            this.failed = failed;
            this.skipped = skipped;
            this.cancelled = cancelled;
            this.durationMs = durationMs;
        }

        public String getExecutionId() { return executionId; }
        public String getDagId() { return dagId; }
        public ExecutionStatus getStatus() { return status; }
        public int getTotalNodes() { return totalNodes; }
        public int getPending() { return pending; }
        public int getReady() { return ready; }
        public int getRunning() { return running; }
        public int getSucceeded() { return succeeded; }
        public int getFailed() { return failed; }
        public int getSkipped() { return skipped; }
        public int getCancelled() { return cancelled; }
        public long getDurationMs() { return durationMs; }

        public double getSuccessRate() {
            if (totalNodes == 0) return 100.0;
            return (double) succeeded / totalNodes * 100;
        }

        @Override
        public String toString() {
            return "ExecutionStats{" +
                    "executionId='" + executionId + '\'' +
                    ", dagId='" + dagId + '\'' +
                    ", status=" + status +
                    ", total=" + totalNodes +
                    ", succeeded=" + succeeded +
                    ", failed=" + failed +
                    ", duration=" + durationMs + "ms" +
                    '}';
        }
    }

    @Override
    public String toString() {
        return "DAGRuntimeState{" +
                "executionId='" + executionId + '\'' +
                ", dagId='" + dagId + '\'' +
                ", status=" + status +
                ", nodeCount=" + nodeStates.size() +
                '}';
    }
}
