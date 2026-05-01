package com.scheduler.dag.lock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.StampedLock;
import java.util.function.Supplier;

/**
 * 节点锁管理器
 * 
 * <p>为DAG图中的每个节点提供细粒度的锁管理。</p>
 * <p>相比全局锁，节点级锁可以大幅提升并发读写吞吐量。</p>
 * 
 * <h3>锁策略：</h3>
 * <ul>
 *   <li>单个节点操作：只锁目标节点</li>
 *   <li>添加依赖：锁from节点和to节点（按顺序避免死锁）</li>
 *   <li>移除依赖：锁from节点和to节点</li>
 *   <li>拓扑排序：使用乐观读 + 快照</li>
 *   <li>环检测：使用乐观读</li>
 * </ul>
 * 
 * <h3>死锁避免：</h3>
 * <p>当需要同时获取多个节点的锁时，始终按节点ID的字典序获取，避免死锁。</p>
 */
public class NodeLockManager {
    private static final Logger logger = LoggerFactory.getLogger(NodeLockManager.class);

    /** 节点ID到锁的映射 */
    private final ConcurrentHashMap<String, StampedLock> nodeLocks = new ConcurrentHashMap<>();

    /** 分段锁（用于全局操作） */
    private final SegmentedLock segmentedLock;

    /**
     * 默认构造函数
     */
    public NodeLockManager() {
        this.segmentedLock = new SegmentedLock();
    }

    /**
     * 带分段锁数量的构造函数
     */
    public NodeLockManager(int segmentCount) {
        this.segmentedLock = new SegmentedLock(segmentCount);
    }

    // ==================== 节点锁获取 ====================

    /**
     * 获取节点的锁
     */
    private StampedLock getOrCreateLock(String nodeId) {
        return nodeLocks.computeIfAbsent(nodeId, k -> new StampedLock());
    }

    // ==================== 单个节点操作 ====================

    /**
     * 对单个节点执行读操作
     *
     * @param nodeId   节点ID
     * @param reader   读取操作
     * @return 读取结果
     */
    public <T> T readNode(String nodeId, Supplier<T> reader) {
        StampedLock lock = getOrCreateLock(nodeId);
        long stamp = lock.readLock();
        try {
            return reader.get();
        } finally {
            lock.unlockRead(stamp);
        }
    }

    /**
     * 对单个节点执行写操作
     *
     * @param nodeId  节点ID
     * @param writer  写入操作
     * @return 写入结果
     */
    public <T> T writeNode(String nodeId, Supplier<T> writer) {
        StampedLock lock = getOrCreateLock(nodeId);
        long stamp = lock.writeLock();
        try {
            return writer.get();
        } finally {
            lock.unlockWrite(stamp);
        }
    }

    /**
     * 对单个节点执行写操作（无返回值）
     */
    public void writeNode(String nodeId, Runnable writer) {
        StampedLock lock = getOrCreateLock(nodeId);
        long stamp = lock.writeLock();
        try {
            writer.run();
        } finally {
            lock.unlockWrite(stamp);
        }
    }

    // ==================== 两个节点操作（添加/移除依赖） ====================

    /**
     * 对两个节点执行操作（按顺序加锁，避免死锁）
     *
     * <p>用于添加/移除依赖等需要同时操作两个节点的场景。</p>
     *
     * @param nodeId1 第一个节点ID
     * @param nodeId2 第二个节点ID
     * @param action  操作
     * @return 操作结果
     */
    public <T> T withTwoNodesWrite(String nodeId1, String nodeId2, TwoNodeAction<T> action) {
        // 按字典序排序，避免死锁
        String first, second;
        boolean reversed;
        if (nodeId1.compareTo(nodeId2) <= 0) {
            first = nodeId1;
            second = nodeId2;
            reversed = false;
        } else {
            first = nodeId2;
            second = nodeId1;
            reversed = true;
        }

        StampedLock lock1 = getOrCreateLock(first);
        StampedLock lock2 = getOrCreateLock(second);

        // 按顺序获取写锁
        long stamp1 = lock1.writeLock();
        long stamp2 = 0;
        try {
            stamp2 = lock2.writeLock();
            if (reversed) {
                return action.execute(second, first);
            } else {
                return action.execute(first, second);
            }
        } finally {
            if (stamp2 != 0) {
                lock2.unlockWrite(stamp2);
            }
            lock1.unlockWrite(stamp1);
        }
    }

    /**
     * 对两个节点执行读操作
     */
    public <T> T withTwoNodesRead(String nodeId1, String nodeId2, TwoNodeAction<T> action) {
        String first, second;
        boolean reversed;
        if (nodeId1.compareTo(nodeId2) <= 0) {
            first = nodeId1;
            second = nodeId2;
            reversed = false;
        } else {
            first = nodeId2;
            second = nodeId1;
            reversed = true;
        }

        StampedLock lock1 = getOrCreateLock(first);
        StampedLock lock2 = getOrCreateLock(second);

        long stamp1 = lock1.readLock();
        long stamp2 = 0;
        try {
            stamp2 = lock2.readLock();
            if (reversed) {
                return action.execute(second, first);
            } else {
                return action.execute(first, second);
            }
        } finally {
            if (stamp2 != 0) {
                lock2.unlockRead(stamp2);
            }
            lock1.unlockRead(stamp1);
        }
    }

    // ==================== 多个节点操作 ====================

    /**
     * 对多个节点执行写操作（按顺序加锁）
     *
     * @param nodeIds 节点ID列表
     * @param action  操作
     * @return 操作结果
     */
    public <T> T withMultipleNodesWrite(Collection<String> nodeIds, MultiNodeAction<T> action) {
        if (nodeIds == null || nodeIds.isEmpty()) {
            return action.execute(Collections.emptySet());
        }

        // 按字典序排序，避免死锁
        List<String> sorted = new ArrayList<>(nodeIds);
        Collections.sort(sorted);

        // 获取所有锁
        Map<String, StampedLock> locks = new LinkedHashMap<>();
        Map<String, Long> stamps = new LinkedHashMap<>();

        try {
            for (String nodeId : sorted) {
                StampedLock lock = getOrCreateLock(nodeId);
                long stamp = lock.writeLock();
                locks.put(nodeId, lock);
                stamps.put(nodeId, stamp);
            }

            return action.execute(new LinkedHashSet<>(sorted));

        } finally {
            // 按获取的逆序释放锁
            List<String> reversed = new ArrayList<>(sorted);
            Collections.reverse(reversed);
            for (String nodeId : reversed) {
                Long stamp = stamps.get(nodeId);
                StampedLock lock = locks.get(nodeId);
                if (stamp != null && lock != null) {
                    lock.unlockWrite(stamp);
                }
            }
        }
    }

    /**
     * 对多个节点执行读操作
     */
    public <T> T withMultipleNodesRead(Collection<String> nodeIds, MultiNodeAction<T> action) {
        if (nodeIds == null || nodeIds.isEmpty()) {
            return action.execute(Collections.emptySet());
        }

        List<String> sorted = new ArrayList<>(nodeIds);
        Collections.sort(sorted);

        Map<String, StampedLock> locks = new LinkedHashMap<>();
        Map<String, Long> stamps = new LinkedHashMap<>();

        try {
            for (String nodeId : sorted) {
                StampedLock lock = getOrCreateLock(nodeId);
                long stamp = lock.readLock();
                locks.put(nodeId, lock);
                stamps.put(nodeId, stamp);
            }

            return action.execute(new LinkedHashSet<>(sorted));

        } finally {
            List<String> reversed = new ArrayList<>(sorted);
            Collections.reverse(reversed);
            for (String nodeId : reversed) {
                Long stamp = stamps.get(nodeId);
                StampedLock lock = locks.get(nodeId);
                if (stamp != null && lock != null) {
                    lock.unlockRead(stamp);
                }
            }
        }
    }

    // ==================== 乐观读操作 ====================

    /**
     * 对单个节点执行乐观读
     */
    public <T> T optimisticReadNode(String nodeId, Supplier<T> reader) {
        StampedLock lock = getOrCreateLock(nodeId);
        long stamp = lock.tryOptimisticRead();
        T result = reader.get();
        if (lock.validate(stamp)) {
            return result;
        }
        // 乐观读失败，降级为悲观读
        stamp = lock.readLock();
        try {
            return reader.get();
        } finally {
            lock.unlockRead(stamp);
        }
    }

    /**
     * 对多个节点执行乐观读（用于环检测、拓扑排序等）
     */
    public <T> T optimisticReadMultiple(Collection<String> nodeIds, Supplier<T> reader) {
        // 尝试乐观读所有节点
        Map<String, StampedLock> locks = new HashMap<>();
        Map<String, Long> stamps = new HashMap<>();
        boolean allOptimistic = true;

        for (String nodeId : nodeIds) {
            StampedLock lock = getOrCreateLock(nodeId);
            long stamp = lock.tryOptimisticRead();
            locks.put(nodeId, lock);
            stamps.put(nodeId, stamp);
            if (stamp == 0) {
                allOptimistic = false;
            }
        }

        // 执行读取
        T result = reader.get();

        // 验证所有乐观读
        boolean allValid = true;
        for (Map.Entry<String, StampedLock> entry : locks.entrySet()) {
            Long stamp = stamps.get(entry.getKey());
            if (stamp != null && stamp != 0) {
                if (!entry.getValue().validate(stamp)) {
                    allValid = false;
                    break;
                }
            }
        }

        if (allValid && allOptimistic) {
            return result;
        }

        // 乐观读失败，降级为悲观读
        return withMultipleNodesRead(nodeIds, ids -> reader.get());
    }

    // ==================== 分段锁委托 ====================

    /**
     * 获取分段锁（用于全局操作）
     */
    public SegmentedLock getSegmentedLock() {
        return segmentedLock;
    }

    // ==================== 锁统计 ====================

    /**
     * 获取锁的节点数量
     */
    public int getLockCount() {
        return nodeLocks.size();
    }

    /**
     * 清理未使用的锁（可选）
     */
    public void cleanUpUnusedLocks() {
        // 这里可以实现定期清理，但实际使用中通常不需要
        // 因为节点被删除时应该主动移除对应的锁
    }

    /**
     * 移除节点的锁
     */
    public void removeLock(String nodeId) {
        nodeLocks.remove(nodeId);
    }

    // ==================== 函数式接口 ====================

    /**
     * 双节点操作
     */
    @FunctionalInterface
    public interface TwoNodeAction<T> {
        T execute(String firstNodeId, String secondNodeId);
    }

    /**
     * 多节点操作
     */
    @FunctionalInterface
    public interface MultiNodeAction<T> {
        T execute(Set<String> nodeIds);
    }
}
