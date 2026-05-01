package com.scheduler.dag;

import com.scheduler.dag.event.DAGEvent;
import com.scheduler.dag.event.DAGEventBus;
import com.scheduler.dag.event.DAGEventType;
import com.scheduler.dag.lock.NodeLockManager;
import com.scheduler.dag.store.DAGDefinition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 增强版DAG图
 * 
 * <p>相比基础DAGGraph，增强版具备以下特性：</p>
 * <ul>
 *   <li><b>分段锁机制</b>：基于节点ID的细粒度锁，提升并发读写吞吐量</li>
 *   <li><b>实时环检测</b>：addDependency时嵌入DFS遍历，瞬间拦截环路操作</li>
 *   <li><b>事件驱动</b>：所有状态变更发布事件，支持监听和扩展</li>
 *   <li><b>状态持久化</b>：支持保存/恢复DAG定义</li>
 * </ul>
 * 
 * <h3>性能优化：</h3>
 * <ul>
 *   <li>单个节点操作：只锁目标节点</li>
 *   <li>添加依赖：按节点ID顺序锁from和to节点，避免死锁</li>
 *   <li>环检测：使用乐观读 + DFS，不阻塞其他操作</li>
 *   <li>拓扑排序：使用快照 + 乐观读</li>
 * </ul>
 */
public class EnhancedDAGGraph {
    private static final Logger logger = LoggerFactory.getLogger(EnhancedDAGGraph.class);

    /** DAG ID */
    private final String dagId;

    /** DAG名称 */
    private final String name;

    /** 节点映射 */
    private final ConcurrentHashMap<String, DAGNode> nodes = new ConcurrentHashMap<>();

    /** 邻接表（from -> to集合） */
    private final ConcurrentHashMap<String, Set<String>> adjacencyList = new ConcurrentHashMap<>();

    /** 反向邻接表（to -> from集合，用于快速查询依赖） */
    private final ConcurrentHashMap<String, Set<String>> reverseAdjacency = new ConcurrentHashMap<>();

    /** DAG状态 */
    private final AtomicReference<DAGGraph.DAGStatus> status = new AtomicReference<>(DAGGraph.DAGStatus.CREATED);

    /** 节点锁管理器 */
    private final NodeLockManager lockManager;

    /** 事件总线 */
    private final DAGEventBus eventBus;

    /** 事件来源标识 */
    private final String eventSource;

    /**
     * 构造函数
     */
    public EnhancedDAGGraph(String dagId, String name) {
        this.dagId = Objects.requireNonNull(dagId);
        this.name = name != null ? name : dagId;
        this.lockManager = new NodeLockManager();
        this.eventBus = DAGEventBus.getInstance();
        this.eventSource = "EnhancedDAGGraph-" + dagId;
    }

    /**
     * 从DAGDefinition创建
     */
    public static EnhancedDAGGraph fromDefinition(DAGDefinition definition) {
        EnhancedDAGGraph graph = new EnhancedDAGGraph(definition.getDagId(), definition.getName());

        // 添加节点
        for (DAGDefinition.NodeDefinition nodeDef : definition.getNodes()) {
            DAGNode node = DAGNode.builder(nodeDef.getNodeId())
                .name(nodeDef.getName())
                .description(nodeDef.getDescription())
                .maxRetries(nodeDef.getMaxRetries())
                .build();
            graph.nodes.put(nodeDef.getNodeId(), node);
            graph.adjacencyList.computeIfAbsent(nodeDef.getNodeId(), k -> ConcurrentHashMap.newKeySet());
            graph.reverseAdjacency.computeIfAbsent(nodeDef.getNodeId(), k -> ConcurrentHashMap.newKeySet());
        }

        // 添加依赖
        Map<String, Set<String>> dependencies = definition.getAllDependencies();
        for (Map.Entry<String, Set<String>> entry : dependencies.entrySet()) {
            String fromNodeId = entry.getKey();
            for (String toNodeId : entry.getValue()) {
                // 直接添加，不经过环检测（假设definition是有效的）
                graph.adjacencyList.get(fromNodeId).add(toNodeId);
                graph.reverseAdjacency.get(toNodeId).add(fromNodeId);
                
                // 更新节点的依赖关系
                DAGNode fromNode = graph.nodes.get(fromNodeId);
                DAGNode toNode = graph.nodes.get(toNodeId);
                if (fromNode != null) {
                    fromNode.addDependent(toNodeId);
                }
                if (toNode != null) {
                    toNode.addDependency(fromNodeId);
                }
            }
        }

        graph.status.set(DAGGraph.DAGStatus.VALIDATED);
        return graph;
    }

    // ==================== 节点管理（带分段锁） ====================

    /**
     * 添加节点
     * 
     * <p>只锁目标节点，不影响其他节点操作。</p>
     */
    public void addNode(DAGNode node) {
        if (node == null) {
            throw new IllegalArgumentException("Node cannot be null");
        }
        String nodeId = node.getNodeId();

        // 使用节点锁
        lockManager.writeNode(nodeId, () -> {
            DAGNode existing = nodes.putIfAbsent(nodeId, node);
            if (existing != null) {
                logger.warn("Node '{}' already exists, replacing", nodeId);
                nodes.put(nodeId, node);
            }

            // 初始化邻接表
            adjacencyList.computeIfAbsent(nodeId, k -> ConcurrentHashMap.newKeySet());
            reverseAdjacency.computeIfAbsent(nodeId, k -> ConcurrentHashMap.newKeySet());

            // 重置状态
            status.set(DAGGraph.DAGStatus.CREATED);

            // 发布事件
            eventBus.publishAsync(DAGEvent.builder(DAGEventType.DEFINITION_UPDATED)
                .dagId(dagId)
                .nodeId(nodeId)
                .source(eventSource)
                .success(true)
                .attribute("action", "addNode")
                .build());

            logger.debug("Added node '{}' to DAG '{}'", nodeId, dagId);
        });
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

        // 获取该节点的所有依赖关系
        Set<String> dependents = new HashSet<>();
        Set<String> dependencies = new HashSet<>();
        
        // 先使用乐观读获取依赖关系
        Set<String> adj = adjacencyList.get(nodeId);
        if (adj != null) {
            dependents.addAll(adj);
        }
        Set<String> rev = reverseAdjacency.get(nodeId);
        if (rev != null) {
            dependencies.addAll(rev);
        }

        // 收集需要加锁的节点
        Set<String> nodesToLock = new HashSet<>();
        nodesToLock.add(nodeId);
        nodesToLock.addAll(dependents);
        nodesToLock.addAll(dependencies);

        // 批量加锁并移除
        return lockManager.withMultipleNodesWrite(nodesToLock, lockedNodeIds -> {
            DAGNode removed = nodes.remove(nodeId);
            if (removed == null) {
                return false;
            }

            // 从邻接表移除
            adjacencyList.remove(nodeId);
            reverseAdjacency.remove(nodeId);

            // 清理其他节点的依赖
            for (String dependent : dependents) {
                Set<String> revDeps = reverseAdjacency.get(dependent);
                if (revDeps != null) {
                    revDeps.remove(nodeId);
                }
                DAGNode depNode = nodes.get(dependent);
                if (depNode != null) {
                    depNode.removeDependency(nodeId);
                }
            }

            for (String dependency : dependencies) {
                Set<String> deps = adjacencyList.get(dependency);
                if (deps != null) {
                    deps.remove(nodeId);
                }
                DAGNode depNode = nodes.get(dependency);
                if (depNode != null) {
                    depNode.removeDependent(nodeId);
                }
            }

            // 重置状态
            status.set(DAGGraph.DAGStatus.CREATED);

            // 发布事件
            eventBus.publishAsync(DAGEvent.builder(DAGEventType.DEFINITION_UPDATED)
                .dagId(dagId)
                .nodeId(nodeId)
                .source(eventSource)
                .success(true)
                .attribute("action", "removeNode")
                .build());

            logger.debug("Removed node '{}' from DAG '{}'", nodeId, dagId);
            return true;
        });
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

    // ==================== 依赖管理（带实时环检测） ====================

    /**
     * 添加依赖关系（带实时环检测）
     * 
     * <p>核心改进：在建立依赖关系前，使用DFS检测是否会形成环。</p>
     * <p>如果添加后会形成环，立即抛出异常。</p>
     * 
     * <h3>锁策略：</h3>
     * <ol>
     *   <li>乐观读：获取当前邻接表进行环检测</li>
     *   <li>如果无环：按顺序加锁from和to节点，然后添加依赖</li>
     *   <li>如果有环：直接抛出异常</li>
     * </ol>
     *
     * @param fromNodeId 前驱节点ID
     * @param toNodeId   后继节点ID
     * @throws CycleDetectedException 如果添加后会形成环
     */
    public void addDependency(String fromNodeId, String toNodeId) {
        if (fromNodeId == null || toNodeId == null) {
            throw new IllegalArgumentException("Node IDs cannot be null");
        }
        if (fromNodeId.equals(toNodeId)) {
            throw new IllegalArgumentException("Node cannot depend on itself");
        }

        // 检查节点是否存在
        if (!nodes.containsKey(fromNodeId)) {
            throw new IllegalArgumentException("From node not found: " + fromNodeId);
        }
        if (!nodes.containsKey(toNodeId)) {
            throw new IllegalArgumentException("To node not found: " + toNodeId);
        }

        // 第一步：乐观读 + 环检测
        // 检查从toNode出发是否能到达fromNode（即是否会形成环 from -> to -> ... -> from）
        if (detectCycleOptimistic(fromNodeId, toNodeId)) {
            // 有环，抛出异常
            String cyclePath = findCyclePath(fromNodeId, toNodeId);
            String message = "Cycle detected when adding dependency: " + fromNodeId + " -> " + toNodeId 
                + ". Cycle path: " + cyclePath;
            
            // 发布环检测事件
            eventBus.publishAsync(DAGEvent.cycleDetected(dagId, fromNodeId, toNodeId, cyclePath, eventSource));
            
            logger.error(message);
            throw new CycleDetectedException(message);
        }

        // 第二步：加锁并添加依赖
        // 按节点ID字典序加锁，避免死锁
        lockManager.withTwoNodesWrite(fromNodeId, toNodeId, (first, second) -> {
            // 再次检查（防止并发修改）
            Set<String> adj = adjacencyList.get(fromNodeId);
            if (adj != null && adj.contains(toNodeId)) {
                logger.debug("Dependency {} -> {} already exists", fromNodeId, toNodeId);
                return null;
            }

            // 添加邻接关系
            adjacencyList.computeIfAbsent(fromNodeId, k -> ConcurrentHashMap.newKeySet()).add(toNodeId);
            reverseAdjacency.computeIfAbsent(toNodeId, k -> ConcurrentHashMap.newKeySet()).add(fromNodeId);

            // 更新节点的依赖关系
            DAGNode fromNode = nodes.get(fromNodeId);
            DAGNode toNode = nodes.get(toNodeId);
            if (fromNode != null) {
                fromNode.addDependent(toNodeId);
            }
            if (toNode != null) {
                toNode.addDependency(fromNodeId);
            }

            // 重置状态
            status.set(DAGGraph.DAGStatus.CREATED);

            // 发布事件
            eventBus.publishAsync(DAGEvent.dependencyAdded(dagId, fromNodeId, toNodeId, eventSource));

            logger.debug("Added dependency: {} -> {} in DAG '{}'", fromNodeId, toNodeId, dagId);
            return null;
        });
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

        lockManager.withTwoNodesWrite(fromNodeId, toNodeId, (first, second) -> {
            // 从邻接表移除
            Set<String> adj = adjacencyList.get(fromNodeId);
            if (adj != null) {
                adj.remove(toNodeId);
            }
            Set<String> rev = reverseAdjacency.get(toNodeId);
            if (rev != null) {
                rev.remove(fromNodeId);
            }

            // 更新节点的依赖关系
            DAGNode fromNode = nodes.get(fromNodeId);
            DAGNode toNode = nodes.get(toNodeId);
            if (fromNode != null) {
                fromNode.removeDependent(toNodeId);
            }
            if (toNode != null) {
                toNode.removeDependency(fromNodeId);
            }

            // 重置状态
            status.set(DAGGraph.DAGStatus.CREATED);

            // 发布事件
            eventBus.publishAsync(DAGEvent.builder(DAGEventType.DEPENDENCY_REMOVED)
                .dagId(dagId)
                .source(eventSource)
                .success(true)
                .attribute("fromNode", fromNodeId)
                .attribute("toNode", toNodeId)
                .build());

            logger.debug("Removed dependency: {} -> {} from DAG '{}'", fromNodeId, toNodeId, dagId);
            return null;
        });
    }

    // ==================== 实时环检测核心算法 ====================

    /**
     * 乐观环检测
     * 
     * <p>检查添加 from -> to 依赖后是否会形成环。</p>
     * <p>检测逻辑：从 to 出发，看是否能到达 from。</p>
     * <p>如果能到达，说明添加后会形成环：from -> to -> ... -> from</p>
     *
     * @param from 前驱节点
     * @param to   后继节点
     * @return true 表示会形成环
     */
    private boolean detectCycleOptimistic(String from, String to) {
        // 使用乐观读访问邻接表
        // DFS：从 to 出发，看是否能到达 from
        Set<String> visited = new HashSet<>();
        Deque<String> stack = new ArrayDeque<>();
        stack.push(to);

        while (!stack.isEmpty()) {
            String current = stack.pop();
            if (current.equals(from)) {
                // 找到了！说明有环
                return true;
            }
            if (visited.contains(current)) {
                continue;
            }
            visited.add(current);

            // 获取当前节点的后继
            Set<String> nextNodes = adjacencyList.get(current);
            if (nextNodes != null) {
                for (String next : nextNodes) {
                    if (!visited.contains(next)) {
                        stack.push(next);
                    }
                }
            }
        }

        return false;
    }

    /**
     * 查找环的路径
     * 
     * <p>返回从 from 到 to 再回到 from 的完整路径。</p>
     */
    private String findCyclePath(String from, String to) {
        // 先找从 to 到 from 的路径
        List<String> path = findPath(to, from);
        if (path.isEmpty()) {
            return from + " -> " + to + " -> ?";
        }
        // 完整路径是 from -> to -> ... -> from
        StringBuilder sb = new StringBuilder();
        sb.append(from).append(" -> ");
        for (String node : path) {
            sb.append(node).append(" -> ");
        }
        sb.append(from);
        return sb.toString();
    }

    /**
     * 查找从 start 到 end 的路径
     */
    private List<String> findPath(String start, String end) {
        // BFS查找路径
        Queue<String> queue = new LinkedList<>();
        Map<String, String> parent = new HashMap<>();
        Set<String> visited = new HashSet<>();

        queue.offer(start);
        visited.add(start);

        while (!queue.isEmpty()) {
            String current = queue.poll();
            if (current.equals(end)) {
                // 重建路径
                List<String> path = new ArrayList<>();
                String node = end;
                while (node != null) {
                    path.add(0, node);
                    node = parent.get(node);
                }
                return path;
            }

            Set<String> nextNodes = adjacencyList.get(current);
            if (nextNodes != null) {
                for (String next : nextNodes) {
                    if (!visited.contains(next)) {
                        visited.add(next);
                        parent.put(next, current);
                        queue.offer(next);
                    }
                }
            }
        }

        return Collections.emptyList();
    }

    // ==================== 拓扑排序和验证 ====================

    /**
     * 验证DAG
     * 
     * <p>使用乐观读 + 拓扑排序验证。</p>
     */
    public boolean validate() {
        try {
            topologicalSort();
            status.set(DAGGraph.DAGStatus.VALIDATED);
            return true;
        } catch (CycleDetectedException e) {
            logger.warn("Cycle detected in DAG '{}': {}", dagId, e.getMessage());
            return false;
        }
    }

    /**
     * 拓扑排序
     * 
     * <p>使用乐观读 + Kahn算法。</p>
     */
    public List<String> topologicalSort() throws CycleDetectedException {
        // 第一步：使用乐观读获取快照
        Map<String, Integer> inDegree = new LinkedHashMap<>();
        for (String nodeId : nodes.keySet()) {
            inDegree.put(nodeId, 0);
        }

        // 计算入度
        for (String nodeId : nodes.keySet()) {
            Set<String> deps = reverseAdjacency.get(nodeId);
            if (deps != null) {
                inDegree.put(nodeId, deps.size());
            }
        }

        // Kahn算法
        Queue<String> queue = new LinkedList<>();
        List<String> result = new ArrayList<>();

        for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                queue.offer(entry.getKey());
            }
        }

        while (!queue.isEmpty()) {
            String nodeId = queue.poll();
            result.add(nodeId);

            Set<String> dependents = adjacencyList.get(nodeId);
            if (dependents != null) {
                for (String dep : dependents) {
                    int newInDegree = inDegree.get(dep) - 1;
                    inDegree.put(dep, newInDegree);
                    if (newInDegree == 0) {
                        queue.offer(dep);
                    }
                }
            }
        }

        // 检查是否有环
        if (result.size() != nodes.size()) {
            Set<String> cycleNodes = new LinkedHashSet<>();
            for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
                if (entry.getValue() > 0) {
                    cycleNodes.add(entry.getKey());
                }
            }
            throw new CycleDetectedException("Cycle detected in DAG. Nodes in cycle: " + cycleNodes);
        }

        return result;
    }

    // ==================== 起始/结束节点 ====================

    /**
     * 获取起始节点（入度为0）
     */
    public List<String> getStartNodes() {
        List<String> startNodes = new ArrayList<>();
        for (Map.Entry<String, Set<String>> entry : reverseAdjacency.entrySet()) {
            if (entry.getValue() == null || entry.getValue().isEmpty()) {
                startNodes.add(entry.getKey());
            }
        }
        return startNodes;
    }

    /**
     * 获取结束节点（出度为0）
     */
    public List<String> getEndNodes() {
        List<String> endNodes = new ArrayList<>();
        for (Map.Entry<String, Set<String>> entry : adjacencyList.entrySet()) {
            if (entry.getValue() == null || entry.getValue().isEmpty()) {
                endNodes.add(entry.getKey());
            }
        }
        return endNodes;
    }

    // ==================== 状态管理 ====================

    public void markReady() {
        status.compareAndSet(DAGGraph.DAGStatus.VALIDATED, DAGGraph.DAGStatus.READY);
        status.compareAndSet(DAGGraph.DAGStatus.CREATED, DAGGraph.DAGStatus.READY);
    }

    public void markRunning() {
        if (status.compareAndSet(DAGGraph.DAGStatus.READY, DAGGraph.DAGStatus.RUNNING) ||
            status.compareAndSet(DAGGraph.DAGStatus.VALIDATED, DAGGraph.DAGStatus.RUNNING)) {
            eventBus.publishAsync(DAGEvent.executionStarted(dagId, null, eventSource));
        }
    }

    public DAGGraph.DAGStatus getStatus() {
        return status.get();
    }

    // ==================== 转换为DAGDefinition ====================

    /**
     * 转换为DAGDefinition（用于持久化）
     */
    public DAGDefinition toDefinition() {
        DAGDefinition definition = new DAGDefinition(dagId, name, null, eventSource);

        // 添加节点
        for (DAGNode node : nodes.values()) {
            DAGDefinition.NodeDefinition nodeDef = new DAGDefinition.NodeDefinition(
                node.getNodeId(),
                node.getName(),
                node.getDescription(),
                "default",
                null,
                null,
                node.getMaxRetries(),
                30000
            );
            // 复制属性
            for (Map.Entry<String, Object> entry : node.getAttributes().entrySet()) {
                nodeDef.setAttribute(entry.getKey(), entry.getValue());
            }
            definition.addNode(nodeDef);
        }

        // 添加依赖
        for (Map.Entry<String, Set<String>> entry : adjacencyList.entrySet()) {
            String from = entry.getKey();
            for (String to : entry.getValue()) {
                definition.addDependency(from, to);
            }
        }

        return definition;
    }

    // ==================== 统计 ====================

    /**
     * 获取统计信息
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
            adjacencyList.size()
        );
    }

    // ==================== Getter ====================

    public String getDagId() { return dagId; }
    public String getName() { return name; }
    public Map<String, Set<String>> getAdjacencyList() {
        Map<String, Set<String>> copy = new LinkedHashMap<>();
        for (Map.Entry<String, Set<String>> entry : adjacencyList.entrySet()) {
            copy.put(entry.getKey(), new LinkedHashSet<>(entry.getValue()));
        }
        return copy;
    }
    public Map<String, Set<String>> getReverseAdjacency() {
        Map<String, Set<String>> copy = new LinkedHashMap<>();
        for (Map.Entry<String, Set<String>> entry : reverseAdjacency.entrySet()) {
            copy.put(entry.getKey(), new LinkedHashSet<>(entry.getValue()));
        }
        return copy;
    }

    // ==================== 内部类 ====================

    /**
     * 环检测异常
     */
    public static class CycleDetectedException extends RuntimeException {
        public CycleDetectedException(String message) {
            super(message);
        }
    }

    /**
     * DAG统计信息
     */
    public static class DAGStats {
        private final String dagId;
        private final String name;
        private final DAGGraph.DAGStatus status;
        private final int totalNodes;
        private final int pending;
        private final int ready;
        private final int running;
        private final int succeeded;
        private final int failed;
        private final int skipped;
        private final int dependencyCount;

        public DAGStats(String dagId, String name, DAGGraph.DAGStatus status,
                        int totalNodes, int pending, int ready, int running,
                        int succeeded, int failed, int skipped, int dependencyCount) {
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
            this.dependencyCount = dependencyCount;
        }

        public String getDagId() { return dagId; }
        public String getName() { return name; }
        public DAGGraph.DAGStatus getStatus() { return status; }
        public int getTotalNodes() { return totalNodes; }
        public int getPending() { return pending; }
        public int getReady() { return ready; }
        public int getRunning() { return running; }
        public int getSucceeded() { return succeeded; }
        public int getFailed() { return failed; }
        public int getSkipped() { return skipped; }
        public int getDependencyCount() { return dependencyCount; }

        @Override
        public String toString() {
            return "DAGStats{" +
                    "dagId='" + dagId + '\'' +
                    ", name='" + name + '\'' +
                    ", status=" + status +
                    ", totalNodes=" + totalNodes +
                    ", pending=" + pending +
                    ", ready=" + ready +
                    ", running=" + running +
                    ", succeeded=" + succeeded +
                    ", failed=" + failed +
                    ", skipped=" + skipped +
                    ", dependencyCount=" + dependencyCount +
                    '}';
        }
    }

    @Override
    public String toString() {
        return "EnhancedDAGGraph{" +
                "dagId='" + dagId + '\'' +
                ", name='" + name + '\'' +
                ", nodeCount=" + nodes.size() +
                ", status=" + status +
                '}';
    }
}
