package com.scheduler.dag.store;

import java.io.Serializable;
import java.util.*;

/**
 * DAG定义（静态配置）
 * 
 * <p>表示DAG的静态定义，包含节点和依赖关系的配置信息。</p>
 * <p>此部分不经常变化，适合持久化到关系型数据库。</p>
 * 
 * <h3>设计原则：</h3>
 * <ul>
 *   <li>与运行时状态完全分离</li>
 *   <li>可序列化，支持持久化</li>
 *   <li>版本控制，支持更新</li>
 *   <li>依赖关系显式声明</li>
 * </ul>
 */
public class DAGDefinition implements Serializable {
    private static final long serialVersionUID = 1L;

    /** DAG唯一标识 */
    private final String dagId;

    /** DAG名称 */
    private final String name;

    /** DAG描述 */
    private final String description;

    /** 版本号 */
    private final int version;

    /** 节点定义映射 */
    private final Map<String, NodeDefinition> nodes = new LinkedHashMap<>();

    /** 依赖关系（from -> to集合） */
    private final Map<String, Set<String>> dependencies = new LinkedHashMap<>();

    /** 反向依赖关系（to -> from集合） */
    private final Map<String, Set<String>> reverseDependencies = new LinkedHashMap<>();

    /** 标签 */
    private final Set<String> tags = new LinkedHashSet<>();

    /** 属性 */
    private final Map<String, Object> attributes = new LinkedHashMap<>();

    /** 创建时间 */
    private final long createdAt;

    /** 更新时间 */
    private volatile long updatedAt;

    /** 创建者 */
    private final String createdBy;

    /**
     * 构造函数
     */
    public DAGDefinition(String dagId, String name, String description, String createdBy) {
        this.dagId = Objects.requireNonNull(dagId);
        this.name = name != null ? name : dagId;
        this.description = description;
        this.version = 1;
        this.createdAt = System.currentTimeMillis();
        this.updatedAt = this.createdAt;
        this.createdBy = createdBy;
    }

    // ==================== 节点管理 ====================

    /**
     * 添加节点定义
     */
    public void addNode(NodeDefinition node) {
        if (node == null) {
            throw new IllegalArgumentException("Node cannot be null");
        }
        String nodeId = node.getNodeId();
        if (nodes.containsKey(nodeId)) {
            throw new IllegalArgumentException("Node already exists: " + nodeId);
        }
        nodes.put(nodeId, node);
        dependencies.computeIfAbsent(nodeId, k -> new LinkedHashSet<>());
        reverseDependencies.computeIfAbsent(nodeId, k -> new LinkedHashSet<>());
        updatedAt = System.currentTimeMillis();
    }

    /**
     * 获取节点定义
     */
    public NodeDefinition getNode(String nodeId) {
        return nodes.get(nodeId);
    }

    /**
     * 检查是否包含节点
     */
    public boolean hasNode(String nodeId) {
        return nodes.containsKey(nodeId);
    }

    /**
     * 获取所有节点ID
     */
    public Set<String> getNodeIds() {
        return new LinkedHashSet<>(nodes.keySet());
    }

    /**
     * 获取所有节点定义
     */
    public Collection<NodeDefinition> getNodes() {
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
     * 添加依赖关系（from -> to）
     *
     * <p>表示 from 节点完成后，to 节点才能执行。</p>
     */
    public void addDependency(String fromNodeId, String toNodeId) {
        if (fromNodeId == null || toNodeId == null) {
            throw new IllegalArgumentException("Node IDs cannot be null");
        }
        if (fromNodeId.equals(toNodeId)) {
            throw new IllegalArgumentException("Node cannot depend on itself");
        }
        if (!nodes.containsKey(fromNodeId)) {
            throw new IllegalArgumentException("From node not found: " + fromNodeId);
        }
        if (!nodes.containsKey(toNodeId)) {
            throw new IllegalArgumentException("To node not found: " + toNodeId);
        }

        // 添加正向依赖
        dependencies.computeIfAbsent(fromNodeId, k -> new LinkedHashSet<>()).add(toNodeId);
        // 添加反向依赖
        reverseDependencies.computeIfAbsent(toNodeId, k -> new LinkedHashSet<>()).add(fromNodeId);

        updatedAt = System.currentTimeMillis();
    }

    /**
     * 移除依赖关系
     */
    public void removeDependency(String fromNodeId, String toNodeId) {
        if (fromNodeId == null || toNodeId == null) {
            return;
        }
        Set<String> toSet = dependencies.get(fromNodeId);
        if (toSet != null) {
            toSet.remove(toNodeId);
        }
        Set<String> fromSet = reverseDependencies.get(toNodeId);
        if (fromSet != null) {
            fromSet.remove(fromNodeId);
        }
        updatedAt = System.currentTimeMillis();
    }

    /**
     * 获取节点的后继节点（依赖该节点的节点）
     */
    public Set<String> getDependents(String nodeId) {
        Set<String> dependents = dependencies.get(nodeId);
        return dependents != null ? new LinkedHashSet<>(dependents) : Collections.emptySet();
    }

    /**
     * 获取节点的前驱节点（该节点依赖的节点）
     */
    public Set<String> getDependencies(String nodeId) {
        Set<String> deps = reverseDependencies.get(nodeId);
        return deps != null ? new LinkedHashSet<>(deps) : Collections.emptySet();
    }

    /**
     * 获取所有依赖关系
     */
    public Map<String, Set<String>> getAllDependencies() {
        Map<String, Set<String>> copy = new LinkedHashMap<>();
        for (Map.Entry<String, Set<String>> entry : dependencies.entrySet()) {
            copy.put(entry.getKey(), new LinkedHashSet<>(entry.getValue()));
        }
        return copy;
    }

    // ==================== 拓扑排序 ====================

    /**
     * 计算入度表
     */
    public Map<String, Integer> calculateInDegrees() {
        Map<String, Integer> inDegrees = new LinkedHashMap<>();
        for (String nodeId : nodes.keySet()) {
            inDegrees.put(nodeId, 0);
        }
        for (String nodeId : nodes.keySet()) {
            for (String dep : getDependencies(nodeId)) {
                inDegrees.put(nodeId, inDegrees.get(nodeId) + 1);
            }
        }
        return inDegrees;
    }

    /**
     * 获取起始节点（入度为0的节点）
     */
    public List<String> getStartNodes() {
        List<String> startNodes = new ArrayList<>();
        for (Map.Entry<String, NodeDefinition> entry : nodes.entrySet()) {
            String nodeId = entry.getKey();
            if (getDependencies(nodeId).isEmpty()) {
                startNodes.add(nodeId);
            }
        }
        return startNodes;
    }

    /**
     * 获取结束节点（出度为0的节点）
     */
    public List<String> getEndNodes() {
        List<String> endNodes = new ArrayList<>();
        for (Map.Entry<String, NodeDefinition> entry : nodes.entrySet()) {
            String nodeId = entry.getKey();
            if (getDependents(nodeId).isEmpty()) {
                endNodes.add(nodeId);
            }
        }
        return endNodes;
    }

    // ==================== 标签和属性 ====================

    public void addTag(String tag) {
        if (tag != null) {
            tags.add(tag);
            updatedAt = System.currentTimeMillis();
        }
    }

    public void removeTag(String tag) {
        tags.remove(tag);
    }

    public boolean hasTag(String tag) {
        return tags.contains(tag);
    }

    public Set<String> getTags() {
        return new LinkedHashSet<>(tags);
    }

    public void setAttribute(String key, Object value) {
        if (key != null) {
            if (value != null) {
                attributes.put(key, value);
            } else {
                attributes.remove(key);
            }
            updatedAt = System.currentTimeMillis();
        }
    }

    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String key) {
        return (T) attributes.get(key);
    }

    public Map<String, Object> getAttributes() {
        return new LinkedHashMap<>(attributes);
    }

    // ==================== Getter ====================

    public String getDagId() { return dagId; }
    public String getName() { return name; }
    public String getDescription() { return description; }
    public int getVersion() { return version; }
    public long getCreatedAt() { return createdAt; }
    public long getUpdatedAt() { return updatedAt; }
    public String getCreatedBy() { return createdBy; }

    // ==================== 节点定义内部类 ====================

    /**
     * 节点定义
     * 
     * <p>表示DAG中一个节点的静态定义。</p>
     */
    public static class NodeDefinition implements Serializable {
        private static final long serialVersionUID = 1L;

        /** 节点ID */
        private final String nodeId;

        /** 节点名称 */
        private final String name;

        /** 节点描述 */
        private final String description;

        /** 节点类型 */
        private final String nodeType;

        /** 任务类型（用于确定如何执行） */
        private final String jobType;

        /** 任务配置（JSON格式） */
        private final String jobConfig;

        /** 最大重试次数 */
        private final int maxRetries;

        /** 超时时间（毫秒） */
        private final long timeoutMs;

        /** 属性 */
        private final Map<String, Object> attributes = new LinkedHashMap<>();

        /**
         * 构造函数
         */
        public NodeDefinition(String nodeId, String name, String description,
                              String nodeType, String jobType, String jobConfig,
                              int maxRetries, long timeoutMs) {
            this.nodeId = Objects.requireNonNull(nodeId);
            this.name = name != null ? name : nodeId;
            this.description = description;
            this.nodeType = nodeType != null ? nodeType : "default";
            this.jobType = jobType;
            this.jobConfig = jobConfig;
            this.maxRetries = Math.max(0, maxRetries);
            this.timeoutMs = timeoutMs > 0 ? timeoutMs : 30000; // 默认30秒
        }

        // ==================== Getter ====================

        public String getNodeId() { return nodeId; }
        public String getName() { return name; }
        public String getDescription() { return description; }
        public String getNodeType() { return nodeType; }
        public String getJobType() { return jobType; }
        public String getJobConfig() { return jobConfig; }
        public int getMaxRetries() { return maxRetries; }
        public long getTimeoutMs() { return timeoutMs; }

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
            return new LinkedHashMap<>(attributes);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            NodeDefinition that = (NodeDefinition) o;
            return Objects.equals(nodeId, that.nodeId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(nodeId);
        }

        @Override
        public String toString() {
            return "NodeDefinition{" +
                    "nodeId='" + nodeId + '\'' +
                    ", name='" + name + '\'' +
                    ", nodeType='" + nodeType + '\'' +
                    '}';
        }
    }

    @Override
    public String toString() {
        return "DAGDefinition{" +
                "dagId='" + dagId + '\'' +
                ", name='" + name + '\'' +
                ", nodeCount=" + nodes.size() +
                ", version=" + version +
                '}';
    }
}
