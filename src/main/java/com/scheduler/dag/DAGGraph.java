package com.scheduler.dag;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * DAG图
 * 
 * <p>管理整个DAG的节点和依赖关系，提供：</p>
 * <ul>
 *   <li>节点管理：添加、删除、查询节点</li>
 *   <li>依赖管理：建立节点间的依赖关系</li>
 *   <li>拓扑排序：检查环、生成执行顺序</li>
 *   <li>状态管理：DAG整体状态</li>
 * </ul>
 * 
 * <p>DAG示例：</p>
 * <pre>
 * DAGGraph graph = new DAGGraph("data-pipeline");
 * 
 * graph.addNode(DAGNode.builder("extract")
 *     .name("数据抽取")
 *     .build());
 * 
 * graph.addNode(DAGNode.builder("transform")
 *     .name("数据转换")
 *     .dependsOn("extract")
 *     .build());
 * 
 * graph.addNode(DAGNode.builder("load")
 *     .name("数据加载")
 *     .dependsOn("transform")
 *     .build());
 * 
 * // 拓扑排序：extract -> transform -> load
 * List<String> order = graph.topologicalSort();
 * </pre>
 */
public class DAGGraph {
    private static final Logger logger = LoggerFactory.getLogger(DAGGraph.class);

    /** DAG状态 */
    public enum DAGStatus {
        /** 新建 */
        CREATED,
        /** 验证通过（无环） */
        VALIDATED,
        /** 准备执行 */
        READY,
        /** 执行中 */
        RUNNING,
        /** 执行成功 */
        SUCCEEDED,
        /** 执行失败 */
        FAILED,
        /** 已取消 */
        CANCELLED
    }

    /** DAG ID */
    private final String dagId;

    /** DAG名称 */
    private final String name;

    /** DAG描述 */
    private final String description;

    /** 所有节点 */
    private final ConcurrentHashMap<String, DAGNode> nodes = new ConcurrentHashMap<>();

    /** 入度表（用于拓扑排序） */
    private final ConcurrentHashMap<String, Integer> inDegrees = new ConcurrentHashMap<>();

    /** 出度表 */
    private final ConcurrentHashMap<String, Set<String>> adjacencyList = new ConcurrentHashMap<>();

    /** DAG状态 */
    private final AtomicReference<DAGStatus> status = new AtomicReference<>(DAGStatus.CREATED);

    /** 开始时间 */
    private volatile long startTime = 0;

    /** 结束时间 */
    private volatile long endTime = 0;

    /** 读写锁 */
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    /** 创建时间 */
    private final long createdAt;

    /** DAG属性 */
    private final Map<String, Object> attributes = new ConcurrentHashMap<>();

    /**
     * 构造函数
     *
     * @param dagId DAG ID
     */
    public DAGGraph(String dagId) {
        this(dagId, dagId, null);
    }

    /**
     * 构造函数
     *
     * @param dagId       DAG ID
     * @param name        DAG名称
     * @param description DAG描述
     */
    public DAGGraph(String dagId, String name, String description) {
        this.dagId = dagId;
        this.name = name != null ? name : dagId;
        this.description = description;
        this.createdAt = System.currentTimeMillis();
    }

    // ==================== 获取器 ====================

    public String getDagId() { return dagId; }
    public String getName() { return name; }
    public String getDescription() { return description; }
    public DAGStatus getStatus() { return status.get(); }
    public long getStartTime() { return startTime; }
    public long getEndTime() { return endTime; }
    public long getCreatedAt() { return createdAt; }

    /**
     * 获取持续时间（毫秒）
     */
    public long getDurationMillis() {
        if (startTime == 0) return 0;
        if (endTime == 0) return System.currentTimeMillis() - startTime;
        return endTime - startTime;
    }

    // ==================== 节点管理 ====================

    /**
     * 添加节点
     */
    public void addNode(DAGNode node) {
        if (node == null) {
            throw new IllegalArgumentException("Node cannot be null");
        }

        lock.writeLock().lock();
        try {
            String nodeId = node.getNodeId();
            
            if (nodes.containsKey(nodeId)) {
                logger.warn("Node '{}' already exists in DAG '{}', replacing", nodeId, dagId);
            }

            nodes.put(nodeId, node);
            adjacencyList.computeIfAbsent(nodeId, k -> new LinkedHashSet<>());
            
            // 重置状态，需要重新验证
            status.set(DAGStatus.CREATED);

            logger.debug("Added node '{}' to DAG '{}'", nodeId, dagId);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 获取节点
     */
    public DAGNode getNode(String nodeId) {
        return nodes.get(nodeId);
    }

    /**
     * 移除节点
     */
    public boolean removeNode(String nodeId) {
        if (nodeId == null) return false;

        lock.writeLock().lock();
        try {
            DAGNode node = nodes.remove(nodeId);
            if (node == null) {
                return false;
            }

            // 从所有节点的依赖和被依赖中移除
            for (DAGNode n : nodes.values()) {
                n.removeDependency(nodeId);
                n.removeDependent(nodeId);
            }

            // 从邻接表和入度表中移除
            adjacencyList.remove(nodeId);
            inDegrees.remove(nodeId);
            for (Set<String> adj : adjacencyList.values()) {
                adj.remove(nodeId);
            }

            status.set(DAGStatus.CREATED);
            logger.debug("Removed node '{}' from DAG '{}'", nodeId, dagId);
            return true;

        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 检查是否包含节点
     */
    public boolean containsNode(String nodeId) {
        return nodes.containsKey(nodeId);
    }

    /**
     * 获取所有节点ID
     */
    public Set<String> getNodeIds() {
        return new LinkedHashSet<>(nodes.keySet());
    }

    /**
     * 获取所有节点
     */
    public Collection<DAGNode> getNodes() {
        return new ArrayList<>(nodes.values());
    }

    /**
     * 获取节点数量
     */
    public int getNodeCount() {
        return nodes.size();
    }

    // ==================== 依赖管理 ====================

    /**
     * 添加依赖关系
     *
     * @param fromNodeId 前驱节点ID
     * @param toNodeId   后继节点ID
     */
    public void addDependency(String fromNodeId, String toNodeId) {
        if (fromNodeId == null || toNodeId == null) {
            throw new IllegalArgumentException("Node IDs cannot be null");
        }
        if (fromNodeId.equals(toNodeId)) {
            throw new IllegalArgumentException("Node cannot depend on itself");
        }

        lock.writeLock().lock();
        try {
            DAGNode fromNode = nodes.get(fromNodeId);
            DAGNode toNode = nodes.get(toNodeId);

            if (fromNode == null) {
                throw new IllegalArgumentException("From node not found: " + fromNodeId);
            }
            if (toNode == null) {
                throw new IllegalArgumentException("To node not found: " + toNodeId);
            }

            // 更新节点的依赖关系
            toNode.addDependency(fromNodeId);
            fromNode.addDependent(toNodeId);

            // 更新邻接表
            adjacencyList.computeIfAbsent(fromNodeId, k -> new LinkedHashSet<>()).add(toNodeId);

            // 重置状态
            status.set(DAGStatus.CREATED);

            logger.debug("Added dependency: {} -> {} in DAG '{}'", fromNodeId, toNodeId, dagId);

        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 批量添加依赖
     */
    public void addDependencies(String fromNodeId, String... toNodeIds) {
        for (String toNodeId : toNodeIds) {
            addDependency(fromNodeId, toNodeId);
        }
    }

    /**
     * 移除依赖关系
     */
    public void removeDependency(String fromNodeId, String toNodeId) {
        if (fromNodeId == null || toNodeId == null) return;

        lock.writeLock().lock();
        try {
            DAGNode fromNode = nodes.get(fromNodeId);
            DAGNode toNode = nodes.get(toNodeId);

            if (fromNode != null) {
                fromNode.removeDependent(toNodeId);
            }
            if (toNode != null) {
                toNode.removeDependency(fromNodeId);
            }

            Set<String> adj = adjacencyList.get(fromNodeId);
            if (adj != null) {
                adj.remove(toNodeId);
            }

            status.set(DAGStatus.CREATED);

        } finally {
            lock.writeLock().unlock();
        }
    }

    // ==================== 拓扑排序 ====================

    /**
     * 验证DAG（检查是否有环）
     *
     * @return true 表示是有效的DAG（无环）
     */
    public boolean validate() {
        lock.readLock().lock();
        try {
            // 尝试拓扑排序，如果失败则说明有环
            try {
                topologicalSort();
                status.set(DAGStatus.VALIDATED);
                return true;
            } catch (CycleDetectedException e) {
                logger.warn("Cycle detected in DAG '{}': {}", dagId, e.getMessage());
                return false;
            }
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * 拓扑排序
     *
     * @return 拓扑排序后的节点ID列表
     * @throws CycleDetectedException 如果检测到环
     */
    public List<String> topologicalSort() throws CycleDetectedException {
        lock.readLock().lock();
        try {
            // 计算入度
            Map<String, Integer> inDegree = new HashMap<>();
            for (String nodeId : nodes.keySet()) {
                inDegree.put(nodeId, 0);
            }

            // 统计每个节点的入度
            for (DAGNode node : nodes.values()) {
                for (String depId : node.getDependencies()) {
                    inDegree.put(node.getNodeId(), inDegree.get(node.getNodeId()) + 1);
                }
            }

            // 使用队列进行拓扑排序
            Queue<String> queue = new LinkedList<>();
            List<String> result = new ArrayList<>();

            // 入度为0的节点入队
            for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
                if (entry.getValue() == 0) {
                    queue.offer(entry.getKey());
                }
            }

            // 处理队列
            while (!queue.isEmpty()) {
                String nodeId = queue.poll();
                result.add(nodeId);

                // 获取该节点的所有后继
                DAGNode node = nodes.get(nodeId);
                if (node != null) {
                    for (String depId : node.getDependents()) {
                        inDegree.put(depId, inDegree.get(depId) - 1);
                        if (inDegree.get(depId) == 0) {
                            queue.offer(depId);
                        }
                    }
                }
            }

            // 检查是否有环
            if (result.size() != nodes.size()) {
                // 找出环中的节点
                Set<String> cycleNodes = new HashSet<>();
                for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
                    if (entry.getValue() > 0) {
                        cycleNodes.add(entry.getKey());
                    }
                }
                throw new CycleDetectedException("Cycle detected in DAG. Nodes in cycle: " + cycleNodes);
            }

            return result;

        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * 获取入度为0的节点（起始节点）
     */
    public List<String> getStartNodes() {
        List<String> startNodes = new ArrayList<>();
        for (DAGNode node : nodes.values()) {
            if (node.getDependencyCount() == 0) {
                startNodes.add(node.getNodeId());
            }
        }
        return startNodes;
    }

    /**
     * 获取出度为0的节点（结束节点）
     */
    public List<String> getEndNodes() {
        List<String> endNodes = new ArrayList<>();
        for (DAGNode node : nodes.values()) {
            if (node.getDependents().isEmpty()) {
                endNodes.add(node.getNodeId());
            }
        }
        return endNodes;
    }

    // ==================== 状态管理 ====================

    /**
     * 标记为就绪
     */
    public void markReady() {
        status.compareAndSet(DAGStatus.VALIDATED, DAGStatus.READY);
        status.compareAndSet(DAGStatus.CREATED, DAGStatus.READY);
    }

    /**
     * 标记为运行中
     */
    public void markRunning() {
        if (status.compareAndSet(DAGStatus.READY, DAGStatus.RUNNING) ||
            status.compareAndSet(DAGStatus.VALIDATED, DAGStatus.RUNNING)) {
            startTime = System.currentTimeMillis();
        }
    }

    /**
     * 标记为成功
     */
    public void markSuccess() {
        if (status.compareAndSet(DAGStatus.RUNNING, DAGStatus.SUCCEEDED)) {
            endTime = System.currentTimeMillis();
        }
    }

    /**
     * 标记为失败
     */
    public void markFailed() {
        if (status.compareAndSet(DAGStatus.RUNNING, DAGStatus.FAILED)) {
            endTime = System.currentTimeMillis();
        }
    }

    /**
     * 标记为取消
     */
    public void markCancelled() {
        status.set(DAGStatus.CANCELLED);
        endTime = System.currentTimeMillis();
    }

    /**
     * 检查是否为结束状态
     */
    public boolean isTerminal() {
        DAGStatus s = status.get();
        return s == DAGStatus.SUCCEEDED || 
               s == DAGStatus.FAILED || 
               s == DAGStatus.CANCELLED;
    }

    /**
     * 检查是否所有节点都完成
     */
    public boolean areAllNodesTerminal() {
        for (DAGNode node : nodes.values()) {
            if (!node.isTerminal()) {
                return false;
            }
        }
        return true;
    }

    /**
     * 检查是否所有节点都成功
     */
    public boolean areAllNodesSucceeded() {
        for (DAGNode node : nodes.values()) {
            if (!node.isSuccess()) {
                return false;
            }
        }
        return true;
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
        return new ConcurrentHashMap<>(attributes);
    }

    // ==================== 统计 ====================

    /**
     * 获取DAG统计
     */
    public DAGStats getStats() {
        int pending = 0, ready = 0, running = 0;
        int succeeded = 0, failed = 0, skipped = 0;

        for (DAGNode node : nodes.values()) {
            switch (node.getStatus()) {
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
                default:
                    break;
            }
        }

        return new DAGStats(
            dagId, name, status.get(),
            nodes.size(), pending, ready, running,
            succeeded, failed, skipped,
            getDurationMillis()
        );
    }

    /**
     * 环检测异常
     */
    public static class CycleDetectedException extends RuntimeException {
        public CycleDetectedException(String message) {
            super(message);
        }
    }

    /**
     * DAG统计
     */
    public static class DAGStats {
        private final String dagId;
        private final String name;
        private final DAGStatus status;
        private final int totalNodes;
        private final int pending;
        private final int ready;
        private final int running;
        private final int succeeded;
        private final int failed;
        private final int skipped;
        private final long durationMs;

        public DAGStats(String dagId, String name, DAGStatus status,
                        int totalNodes, int pending, int ready, int running,
                        int succeeded, int failed, int skipped, long durationMs) {
            this.dagId = dagId;
            this.name = name;
            this.status = status;
            this.totalNodes = totalNodes;
            this.pending = pending;
            this.ready = ready;
            this.running = running;
            this.succeeded = succeeded;
            this.failed = failed;
            this.skipped = skipped;
            this.durationMs = durationMs;
        }

        public String getDagId() { return dagId; }
        public String getName() { return name; }
        public DAGStatus getStatus() { return status; }
        public int getTotalNodes() { return totalNodes; }
        public int getPending() { return pending; }
        public int getReady() { return ready; }
        public int getRunning() { return running; }
        public int getSucceeded() { return succeeded; }
        public int getFailed() { return failed; }
        public int getSkipped() { return skipped; }
        public long getDurationMs() { return durationMs; }

        @Override
        public String toString() {
            return "DAGStats{" +
                    "dagId='" + dagId + '\'' +
                    ", name='" + name + '\'' +
                    ", status=" + status +
                    ", total=" + totalNodes +
                    ", pending=" + pending +
                    ", ready=" + ready +
                    ", running=" + running +
                    ", succeeded=" + succeeded +
                    ", failed=" + failed +
                    ", skipped=" + skipped +
                    ", duration=" + durationMs + "ms" +
                    '}';
        }
    }

    @Override
    public String toString() {
        return "DAGGraph{" +
                "dagId='" + dagId + '\'' +
                ", name='" + name + '\'' +
                ", status=" + status +
                ", nodeCount=" + nodes.size() +
                '}';
    }
}
