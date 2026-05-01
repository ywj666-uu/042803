package com.scheduler.dag.store;

import java.util.*;
import java.util.concurrent.CompletableFuture;

/**
 * DAG状态存储接口
 * 
 * <p>定义DAG定义和运行时状态的持久化接口。</p>
 * <p>支持多种实现：内存、Redis、MySQL等。</p>
 * 
 * <h3>设计原则：</h3>
 * <ul>
 *   <li>同步API + 异步API</li>
 *   <li>支持批量操作</li>
 *   <li>支持事务（可选）</li>
 *   <li>支持增量更新</li>
 * </ul>
 */
public interface DAGStateStore {

    // ==================== DAG定义管理 ====================

    /**
     * 保存DAG定义
     */
    void saveDefinition(DAGDefinition definition);

    /**
     * 异步保存DAG定义
     */
    default CompletableFuture<Void> saveDefinitionAsync(DAGDefinition definition) {
        return CompletableFuture.runAsync(() -> saveDefinition(definition));
    }

    /**
     * 获取DAG定义
     */
    DAGDefinition getDefinition(String dagId);

    /**
     * 异步获取DAG定义
     */
    default CompletableFuture<DAGDefinition> getDefinitionAsync(String dagId) {
        return CompletableFuture.supplyAsync(() -> getDefinition(dagId));
    }

    /**
     * 删除DAG定义
     */
    boolean deleteDefinition(String dagId);

    /**
     * 检查是否存在DAG定义
     */
    boolean hasDefinition(String dagId);

    /**
     * 获取所有DAG定义ID
     */
    Set<String> getAllDefinitionIds();

    /**
     * 批量保存DAG定义
     */
    default void saveDefinitions(Collection<DAGDefinition> definitions) {
        for (DAGDefinition def : definitions) {
            saveDefinition(def);
        }
    }

    // ==================== 运行时状态管理 ====================

    /**
     * 保存运行时状态
     */
    void saveRuntimeState(DAGRuntimeState state);

    /**
     * 异步保存运行时状态
     */
    default CompletableFuture<Void> saveRuntimeStateAsync(DAGRuntimeState state) {
        return CompletableFuture.runAsync(() -> saveRuntimeState(state));
    }

    /**
     * 获取运行时状态
     */
    DAGRuntimeState getRuntimeState(String executionId);

    /**
     * 异步获取运行时状态
     */
    default CompletableFuture<DAGRuntimeState> getRuntimeStateAsync(String executionId) {
        return CompletableFuture.supplyAsync(() -> getRuntimeState(executionId));
    }

    /**
     * 删除运行时状态
     */
    boolean deleteRuntimeState(String executionId);

    /**
     * 检查是否存在运行时状态
     */
    boolean hasRuntimeState(String executionId);

    /**
     * 获取指定DAG的所有运行时状态ID
     */
    Set<String> getRuntimeStateIds(String dagId);

    /**
     * 获取运行中的运行时状态ID
     */
    Set<String> getRunningExecutionIds();

    // ==================== 节点状态增量更新 ====================

    /**
     * 更新单个节点状态
     */
    void updateNodeState(String executionId, String nodeId, DAGRuntimeState.NodeRuntimeState nodeState);

    /**
     * 异步更新单个节点状态
     */
    default CompletableFuture<Void> updateNodeStateAsync(String executionId, String nodeId, 
                                                           DAGRuntimeState.NodeRuntimeState nodeState) {
        return CompletableFuture.runAsync(() -> updateNodeState(executionId, nodeId, nodeState));
    }

    /**
     * 更新节点状态为成功
     */
    default void markNodeSucceeded(String executionId, String nodeId, Object result) {
        DAGRuntimeState state = getRuntimeState(executionId);
        if (state != null) {
            state.markNodeSucceeded(nodeId, result);
            saveRuntimeState(state);
        }
    }

    /**
     * 更新节点状态为失败
     */
    default void markNodeFailed(String executionId, String nodeId, Throwable error) {
        DAGRuntimeState state = getRuntimeState(executionId);
        if (state != null) {
            state.markNodeFailed(nodeId, error);
            saveRuntimeState(state);
        }
    }

    /**
     * 更新DAG整体状态
     */
    default void updateDAGStatus(String executionId, DAGRuntimeState.ExecutionStatus status) {
        DAGRuntimeState state = getRuntimeState(executionId);
        if (state != null) {
            state.setStatus(status);
            saveRuntimeState(state);
        }
    }

    // ==================== 入度更新 ====================

    /**
     * 减少节点入度
     */
    default int decrementInDegree(String executionId, String nodeId) {
        DAGRuntimeState state = getRuntimeState(executionId);
        if (state != null) {
            int newValue = state.decrementInDegree(nodeId);
            saveRuntimeState(state);
            return newValue;
        }
        return 0;
    }

    // ==================== 快照管理 ====================

    /**
     * 创建执行快照
     */
    default ExecutionSnapshot createSnapshot(String executionId) {
        DAGRuntimeState state = getRuntimeState(executionId);
        if (state == null) {
            return null;
        }
        return new ExecutionSnapshot(
            executionId,
            state.getDagId(),
            state.getStatus(),
            new HashMap<>(state.getNodeStates()),
            new HashMap<>(state.getCurrentInDegrees()),
            new HashSet<>(state.getCompletedNodes()),
            new HashSet<>(state.getFailedNodes()),
            System.currentTimeMillis()
        );
    }

    /**
     * 从快照恢复
     */
    default void restoreFromSnapshot(ExecutionSnapshot snapshot) {
        DAGRuntimeState state = new DAGRuntimeState(
            snapshot.getExecutionId(),
            snapshot.getDagId()
        );
        state.setStatus(snapshot.getStatus());
        // 恢复节点状态
        for (Map.Entry<String, DAGRuntimeState.NodeRuntimeState> entry : snapshot.getNodeStates().entrySet()) {
            state.getOrCreateNodeState(entry.getKey());
            // 这里需要深拷贝或直接设置
        }
        saveRuntimeState(state);
    }

    // ==================== 事务支持 ====================

    /**
     * 开始事务（可选实现）
     */
    default void beginTransaction() {
        // 默认不支持事务
    }

    /**
     * 提交事务（可选实现）
     */
    default void commitTransaction() {
        // 默认不支持事务
    }

    /**
     * 回滚事务（可选实现）
     */
    default void rollbackTransaction() {
        // 默认不支持事务
    }

    /**
     * 是否支持事务
     */
    default boolean supportsTransactions() {
        return false;
    }

    // ==================== 统计 ====================

    /**
     * 获取DAG定义数量
     */
    int getDefinitionCount();

    /**
     * 获取运行时状态数量
     */
    int getRuntimeStateCount();

    /**
     * 清理过期的运行时状态
     */
    int cleanUpExpiredStates(long olderThanMs);

    // ==================== 关闭 ====================

    /**
     * 关闭存储
     */
    void close();

    // ==================== 快照内部类 ====================

    /**
     * 执行快照
     */
    class ExecutionSnapshot implements java.io.Serializable {
        private static final long serialVersionUID = 1L;

        private final String executionId;
        private final String dagId;
        private final DAGRuntimeState.ExecutionStatus status;
        private final Map<String, DAGRuntimeState.NodeRuntimeState> nodeStates;
        private final Map<String, Integer> currentInDegrees;
        private final Set<String> completedNodes;
        private final Set<String> failedNodes;
        private final long snapshotTime;

        public ExecutionSnapshot(String executionId, String dagId, 
                                 DAGRuntimeState.ExecutionStatus status,
                                 Map<String, DAGRuntimeState.NodeRuntimeState> nodeStates,
                                 Map<String, Integer> currentInDegrees,
                                 Set<String> completedNodes,
                                 Set<String> failedNodes,
                                 long snapshotTime) {
            this.executionId = executionId;
            this.dagId = dagId;
            this.status = status;
            this.nodeStates = nodeStates;
            this.currentInDegrees = currentInDegrees;
            this.completedNodes = completedNodes;
            this.failedNodes = failedNodes;
            this.snapshotTime = snapshotTime;
        }

        public String getExecutionId() { return executionId; }
        public String getDagId() { return dagId; }
        public DAGRuntimeState.ExecutionStatus getStatus() { return status; }
        public Map<String, DAGRuntimeState.NodeRuntimeState> getNodeStates() { return nodeStates; }
        public Map<String, Integer> getCurrentInDegrees() { return currentInDegrees; }
        public Set<String> getCompletedNodes() { return completedNodes; }
        public Set<String> getFailedNodes() { return failedNodes; }
        public long getSnapshotTime() { return snapshotTime; }
    }
}
