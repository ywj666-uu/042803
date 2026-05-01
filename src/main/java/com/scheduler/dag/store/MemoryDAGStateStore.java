package com.scheduler.dag.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 内存DAG状态存储实现
 * 
 * <p>基于内存的高性能状态存储，适合单节点部署。</p>
 * <p>支持分段锁提升并发性能。</p>
 * 
 * <h3>特性：</h3>
 * <ul>
 *   <li>高性能：纯内存操作</li>
 *   <li>线程安全：支持并发读写</li>
 *   <li>分段锁：减少锁竞争</li>
 *   <li>索引支持：支持多维度查询</li>
 * </ul>
 */
public class MemoryDAGStateStore implements DAGStateStore {
    private static final Logger logger = LoggerFactory.getLogger(MemoryDAGStateStore.class);

    /** 默认分段数 */
    private static final int DEFAULT_SEGMENT_COUNT = 16;

    /** 分段数 */
    private final int segmentCount;

    /** DAG定义存储（分段） */
    private final Map<String, DAGDefinition>[] definitionSegments;
    private final ReentrantReadWriteLock[] definitionLocks;

    /** 运行时状态存储（分段） */
    private final Map<String, DAGRuntimeState>[] runtimeSegments;
    private final ReentrantReadWriteLock[] runtimeLocks;

    /** DAG到执行ID的索引 */
    private final ConcurrentHashMap<String, Set<String>> dagToExecutions = new ConcurrentHashMap<>();

    /** 运行中的执行ID */
    private final Set<String> runningExecutions = ConcurrentHashMap.newKeySet();

    /** 关闭标志 */
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * 默认构造函数
     */
    public MemoryDAGStateStore() {
        this(DEFAULT_SEGMENT_COUNT);
    }

    /**
     * 带分段数的构造函数
     */
    @SuppressWarnings("unchecked")
    public MemoryDAGStateStore(int segmentCount) {
        this.segmentCount = nextPowerOfTwo(segmentCount);
        
        // 初始化DAG定义存储
        this.definitionSegments = new Map[this.segmentCount];
        this.definitionLocks = new ReentrantReadWriteLock[this.segmentCount];
        for (int i = 0; i < this.segmentCount; i++) {
            definitionSegments[i] = new ConcurrentHashMap<>();
            definitionLocks[i] = new ReentrantReadWriteLock();
        }

        // 初始化运行时状态存储
        this.runtimeSegments = new Map[this.segmentCount];
        this.runtimeLocks = new ReentrantReadWriteLock[this.segmentCount];
        for (int i = 0; i < this.segmentCount; i++) {
            runtimeSegments[i] = new ConcurrentHashMap<>();
            runtimeLocks[i] = new ReentrantReadWriteLock();
        }

        logger.info("MemoryDAGStateStore initialized with {} segments", this.segmentCount);
    }

    /**
     * 获取下一个2的幂次
     */
    private static int nextPowerOfTwo(int value) {
        int highest = Integer.highestOneBit(value);
        if (highest == value) {
            return value;
        }
        return highest << 1;
    }

    /**
     * 根据key获取分段索引
     */
    private int getSegmentIndex(Object key) {
        if (key == null) {
            return 0;
        }
        int hash = spread(key.hashCode());
        return hash & (segmentCount - 1);
    }

    /**
     * 散列函数
     */
    private static int spread(int h) {
        return (h ^ (h >>> 16)) & 0x7fffffff;
    }

    // ==================== DAG定义管理 ====================

    @Override
    public void saveDefinition(DAGDefinition definition) {
        checkClosed();
        if (definition == null) {
            throw new IllegalArgumentException("Definition cannot be null");
        }
        int index = getSegmentIndex(definition.getDagId());
        definitionLocks[index].writeLock().lock();
        try {
            definitionSegments[index].put(definition.getDagId(), definition);
            logger.debug("Saved DAG definition: {}", definition.getDagId());
        } finally {
            definitionLocks[index].writeLock().unlock();
        }
    }

    @Override
    public DAGDefinition getDefinition(String dagId) {
        checkClosed();
        if (dagId == null) {
            return null;
        }
        int index = getSegmentIndex(dagId);
        definitionLocks[index].readLock().lock();
        try {
            return definitionSegments[index].get(dagId);
        } finally {
            definitionLocks[index].readLock().unlock();
        }
    }

    @Override
    public boolean deleteDefinition(String dagId) {
        checkClosed();
        if (dagId == null) {
            return false;
        }
        int index = getSegmentIndex(dagId);
        definitionLocks[index].writeLock().lock();
        try {
            DAGDefinition removed = definitionSegments[index].remove(dagId);
            if (removed != null) {
                logger.debug("Deleted DAG definition: {}", dagId);
                return true;
            }
            return false;
        } finally {
            definitionLocks[index].writeLock().unlock();
        }
    }

    @Override
    public boolean hasDefinition(String dagId) {
        return getDefinition(dagId) != null;
    }

    @Override
    public Set<String> getAllDefinitionIds() {
        checkClosed();
        Set<String> allIds = new LinkedHashSet<>();
        for (int i = 0; i < segmentCount; i++) {
            definitionLocks[i].readLock().lock();
            try {
                allIds.addAll(definitionSegments[i].keySet());
            } finally {
                definitionLocks[i].readLock().unlock();
            }
        }
        return allIds;
    }

    // ==================== 运行时状态管理 ====================

    @Override
    public void saveRuntimeState(DAGRuntimeState state) {
        checkClosed();
        if (state == null) {
            throw new IllegalArgumentException("State cannot be null");
        }
        int index = getSegmentIndex(state.getExecutionId());
        runtimeLocks[index].writeLock().lock();
        try {
            String executionId = state.getExecutionId();
            String dagId = state.getDagId();

            // 保存状态
            runtimeSegments[index].put(executionId, state);

            // 更新索引
            dagToExecutions.computeIfAbsent(dagId, k -> ConcurrentHashMap.newKeySet()).add(executionId);

            // 更新运行中状态
            if (state.getStatus() == DAGRuntimeState.ExecutionStatus.RUNNING) {
                runningExecutions.add(executionId);
            } else if (state.isTerminal()) {
                runningExecutions.remove(executionId);
            }

            logger.debug("Saved runtime state: {} (status: {})", executionId, state.getStatus());

        } finally {
            runtimeLocks[index].writeLock().unlock();
        }
    }

    @Override
    public DAGRuntimeState getRuntimeState(String executionId) {
        checkClosed();
        if (executionId == null) {
            return null;
        }
        int index = getSegmentIndex(executionId);
        runtimeLocks[index].readLock().lock();
        try {
            return runtimeSegments[index].get(executionId);
        } finally {
            runtimeLocks[index].readLock().unlock();
        }
    }

    @Override
    public boolean deleteRuntimeState(String executionId) {
        checkClosed();
        if (executionId == null) {
            return false;
        }
        int index = getSegmentIndex(executionId);
        runtimeLocks[index].writeLock().lock();
        try {
            DAGRuntimeState removed = runtimeSegments[index].remove(executionId);
            if (removed != null) {
                // 从索引中移除
                Set<String> executions = dagToExecutions.get(removed.getDagId());
                if (executions != null) {
                    executions.remove(executionId);
                }
                runningExecutions.remove(executionId);
                logger.debug("Deleted runtime state: {}", executionId);
                return true;
            }
            return false;
        } finally {
            runtimeLocks[index].writeLock().unlock();
        }
    }

    @Override
    public boolean hasRuntimeState(String executionId) {
        return getRuntimeState(executionId) != null;
    }

    @Override
    public Set<String> getRuntimeStateIds(String dagId) {
        checkClosed();
        if (dagId == null) {
            return Collections.emptySet();
        }
        Set<String> executions = dagToExecutions.get(dagId);
        return executions != null ? new LinkedHashSet<>(executions) : Collections.emptySet();
    }

    @Override
    public Set<String> getRunningExecutionIds() {
        checkClosed();
        return new LinkedHashSet<>(runningExecutions);
    }

    // ==================== 节点状态增量更新 ====================

    @Override
    public void updateNodeState(String executionId, String nodeId, DAGRuntimeState.NodeRuntimeState nodeState) {
        checkClosed();
        if (executionId == null || nodeId == null || nodeState == null) {
            return;
        }
        DAGRuntimeState state = getRuntimeState(executionId);
        if (state != null) {
            // 直接更新节点状态
            state.getOrCreateNodeState(nodeId);
            // 这里需要实际复制状态，简化处理：重新保存整个状态
            saveRuntimeState(state);
        }
    }

    // ==================== 统计 ====================

    @Override
    public int getDefinitionCount() {
        checkClosed();
        int count = 0;
        for (int i = 0; i < segmentCount; i++) {
            definitionLocks[i].readLock().lock();
            try {
                count += definitionSegments[i].size();
            } finally {
                definitionLocks[i].readLock().unlock();
            }
        }
        return count;
    }

    @Override
    public int getRuntimeStateCount() {
        checkClosed();
        int count = 0;
        for (int i = 0; i < segmentCount; i++) {
            runtimeLocks[i].readLock().lock();
            try {
                count += runtimeSegments[i].size();
            } finally {
                runtimeLocks[i].readLock().unlock();
            }
        }
        return count;
    }

    @Override
    public int cleanUpExpiredStates(long olderThanMs) {
        checkClosed();
        long cutoffTime = System.currentTimeMillis() - olderThanMs;
        int cleaned = 0;

        for (int i = 0; i < segmentCount; i++) {
            runtimeLocks[i].writeLock().lock();
            try {
                Iterator<Map.Entry<String, DAGRuntimeState>> it = runtimeSegments[i].entrySet().iterator();
                while (it.hasNext()) {
                    Map.Entry<String, DAGRuntimeState> entry = it.next();
                    DAGRuntimeState state = entry.getValue();
                    if (state.isTerminal() && state.getEndTime() > 0 && state.getEndTime() < cutoffTime) {
                        it.remove();
                        // 清理索引
                        Set<String> executions = dagToExecutions.get(state.getDagId());
                        if (executions != null) {
                            executions.remove(state.getExecutionId());
                        }
                        runningExecutions.remove(state.getExecutionId());
                        cleaned++;
                    }
                }
            } finally {
                runtimeLocks[i].writeLock().unlock();
            }
        }

        if (cleaned > 0) {
            logger.info("Cleaned up {} expired runtime states", cleaned);
        }
        return cleaned;
    }

    // ==================== 关闭 ====================

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            logger.info("MemoryDAGStateStore closed");
        }
    }

    private void checkClosed() {
        if (closed.get()) {
            throw new IllegalStateException("Store is closed");
        }
    }

    // ==================== 额外方法 ====================

    /**
     * 获取分段数
     */
    public int getSegmentCount() {
        return segmentCount;
    }

    /**
     * 清空所有数据（用于测试）
     */
    public void clear() {
        for (int i = 0; i < segmentCount; i++) {
            definitionLocks[i].writeLock().lock();
            runtimeLocks[i].writeLock().lock();
            try {
                definitionSegments[i].clear();
                runtimeSegments[i].clear();
            } finally {
                runtimeLocks[i].writeLock().unlock();
                definitionLocks[i].writeLock().unlock();
            }
        }
        dagToExecutions.clear();
        runningExecutions.clear();
        logger.info("MemoryDAGStateStore cleared");
    }
}
