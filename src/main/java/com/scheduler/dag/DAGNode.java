package com.scheduler.dag;

import com.scheduler.kernel.Job;
import com.scheduler.kernel.JobDetail;
import com.scheduler.kernel.JobKey;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * DAG节点
 * 
 * <p>表示DAG中的一个任务节点，包含：</p>
 * <ul>
 *   <li>节点标识：nodeId, name</li>
 *   <li>任务定义：jobDetail, job</li>
 *   <li>依赖关系：dependencies（前驱节点）, dependents（后继节点）</li>
 *   <li>执行状态：status, result</li>
 *   <li>执行上下文：startTime, endTime, duration</li>
 * </ul>
 * 
 * <p>DAG依赖示例：</p>
 * <pre>
 *     A ──▶ B ──▶ D
 *      ╲         ╱
 *       ──▶ C ──
 * 
 * B.dependencies = [A]
 * C.dependencies = [A]
 * D.dependencies = [B, C]
 * </pre>
 */
public class DAGNode {

    /** 节点状态 */
    public enum NodeStatus {
        /** 待执行（依赖未完成） */
        PENDING,
        /** 就绪（依赖已完成，等待执行） */
        READY,
        /** 执行中 */
        RUNNING,
        /** 执行成功 */
        SUCCEEDED,
        /** 执行失败 */
        FAILED,
        /** 被跳过（依赖失败） */
        SKIPPED,
        /** 已取消 */
        CANCELLED
    }

    /** 节点ID */
    private final String nodeId;

    /** 节点名称 */
    private final String name;

    /** 节点描述 */
    private final String description;

    /** 任务详情 */
    private volatile JobDetail jobDetail;

    /** 任务实现 */
    private volatile Job job;

    /** 依赖的节点ID（前驱） */
    private final Set<String> dependencies = new LinkedHashSet<>();

    /** 被依赖的节点ID（后继） */
    private final Set<String> dependents = new LinkedHashSet<>();

    /** 节点状态 */
    private final AtomicReference<NodeStatus> status = new AtomicReference<>(NodeStatus.PENDING);

    /** 开始时间（毫秒） */
    private volatile long startTime = 0;

    /** 结束时间（毫秒） */
    private volatile long endTime = 0;

    /** 重试次数 */
    private volatile int retryCount = 0;

    /** 最大重试次数 */
    private final int maxRetries;

    /** 执行结果 */
    private volatile Object result;

    /** 执行异常 */
    private volatile Throwable exception;

    /** 节点属性 */
    private final Map<String, Object> attributes = new ConcurrentHashMap<>();

    /** 依赖条件（用于条件依赖） */
    private final Map<String, DependencyCondition> dependencyConditions = new ConcurrentHashMap<>();

    /**
     * 依赖条件接口
     */
    @FunctionalInterface
    public interface DependencyCondition {
        /**
         * 检查依赖是否满足
         *
         * @param dependency 依赖的节点
         * @return 是否满足依赖
         */
        boolean isSatisfied(DAGNode dependency);
    }

    /**
     * 构造函数
     *
     * @param nodeId 节点ID
     */
    public DAGNode(String nodeId) {
        this(nodeId, nodeId, null, 0);
    }

    /**
     * 构造函数
     *
     * @param nodeId      节点ID
     * @param name        节点名称
     * @param description 节点描述
     * @param maxRetries  最大重试次数
     */
    public DAGNode(String nodeId, String name, String description, int maxRetries) {
        this.nodeId = nodeId;
        this.name = name != null ? name : nodeId;
        this.description = description;
        this.maxRetries = Math.max(0, maxRetries);
    }

    // ==================== 获取器 ====================

    public String getNodeId() { return nodeId; }
    public String getName() { return name; }
    public String getDescription() { return description; }
    public JobDetail getJobDetail() { return jobDetail; }
    public Job getJob() { return job; }
    public NodeStatus getStatus() { return status.get(); }
    public long getStartTime() { return startTime; }
    public long getEndTime() { return endTime; }
    public int getRetryCount() { return retryCount; }
    public int getMaxRetries() { return maxRetries; }
    public Object getResult() { return result; }
    public Throwable getException() { return exception; }

    /**
     * 获取持续时间（毫秒）
     */
    public long getDurationMillis() {
        if (startTime == 0) return 0;
        if (endTime == 0) return System.currentTimeMillis() - startTime;
        return endTime - startTime;
    }

    /**
     * 是否可以重试
     */
    public boolean canRetry() {
        return retryCount < maxRetries;
    }

    /**
     * 检查是否为结束状态
     */
    public boolean isTerminal() {
        NodeStatus s = status.get();
        return s == NodeStatus.SUCCEEDED || 
               s == NodeStatus.FAILED || 
               s == NodeStatus.SKIPPED || 
               s == NodeStatus.CANCELLED;
    }

    /**
     * 检查是否成功
     */
    public boolean isSuccess() {
        return status.get() == NodeStatus.SUCCEEDED;
    }

    /**
     * 检查是否失败
     */
    public boolean isFailed() {
        return status.get() == NodeStatus.FAILED;
    }

    // ==================== 依赖管理 ====================

    /**
     * 添加依赖
     */
    public void addDependency(String dependencyId) {
        if (dependencyId != null && !dependencyId.equals(nodeId)) {
            dependencies.add(dependencyId);
        }
    }

    /**
     * 添加依赖（带条件）
     */
    public void addDependency(String dependencyId, DependencyCondition condition) {
        addDependency(dependencyId);
        if (condition != null) {
            dependencyConditions.put(dependencyId, condition);
        }
    }

    /**
     * 移除依赖
     */
    public void removeDependency(String dependencyId) {
        dependencies.remove(dependencyId);
        dependencyConditions.remove(dependencyId);
    }

    /**
     * 检查是否依赖某个节点
     */
    public boolean dependsOn(String nodeId) {
        return dependencies.contains(nodeId);
    }

    /**
     * 获取所有依赖
     */
    public Set<String> getDependencies() {
        return new LinkedHashSet<>(dependencies);
    }

    /**
     * 获取依赖数量
     */
    public int getDependencyCount() {
        return dependencies.size();
    }

    /**
     * 添加被依赖
     */
    public void addDependent(String dependentId) {
        if (dependentId != null && !dependentId.equals(nodeId)) {
            dependents.add(dependentId);
        }
    }

    /**
     * 移除被依赖
     */
    public void removeDependent(String dependentId) {
        dependents.remove(dependentId);
    }

    /**
     * 获取所有被依赖
     */
    public Set<String> getDependents() {
        return new LinkedHashSet<>(dependents);
    }

    /**
     * 检查依赖是否满足
     *
     * @param completedNodes 已完成的节点映射
     * @return 是否满足所有依赖
     */
    public boolean areDependenciesSatisfied(Map<String, DAGNode> completedNodes) {
        if (dependencies.isEmpty()) {
            return true;
        }

        for (String depId : dependencies) {
            DAGNode depNode = completedNodes.get(depId);
            
            // 如果依赖节点不存在或未完成
            if (depNode == null || !depNode.isTerminal()) {
                return false;
            }

            // 检查条件（如果有）
            DependencyCondition condition = dependencyConditions.get(depId);
            if (condition != null && !condition.isSatisfied(depNode)) {
                return false;
            }

            // 如果依赖失败且没有条件覆盖
            if (depNode.isFailed() && condition == null) {
                return false;
            }
        }

        return true;
    }

    // ==================== 状态管理 ====================

    /**
     * 设置状态为就绪
     */
    public void markReady() {
        status.compareAndSet(NodeStatus.PENDING, NodeStatus.READY);
    }

    /**
     * 设置状态为运行中
     */
    public void markRunning() {
        if (status.compareAndSet(NodeStatus.READY, NodeStatus.RUNNING) ||
            status.compareAndSet(NodeStatus.PENDING, NodeStatus.RUNNING)) {
            startTime = System.currentTimeMillis();
        }
    }

    /**
     * 设置状态为成功
     */
    public void markSuccess(Object result) {
        if (status.compareAndSet(NodeStatus.RUNNING, NodeStatus.SUCCEEDED)) {
            this.endTime = System.currentTimeMillis();
            this.result = result;
        }
    }

    /**
     * 设置状态为失败
     */
    public void markFailure(Throwable exception) {
        if (status.compareAndSet(NodeStatus.RUNNING, NodeStatus.FAILED)) {
            this.endTime = System.currentTimeMillis();
            this.exception = exception;
        }
    }

    /**
     * 设置状态为跳过
     */
    public void markSkipped(String reason) {
        if (status.compareAndSet(NodeStatus.PENDING, NodeStatus.SKIPPED) ||
            status.compareAndSet(NodeStatus.READY, NodeStatus.SKIPPED)) {
            this.endTime = System.currentTimeMillis();
            setAttribute("skipReason", reason);
        }
    }

    /**
     * 设置状态为取消
     */
    public void markCancelled() {
        status.set(NodeStatus.CANCELLED);
        this.endTime = System.currentTimeMillis();
    }

    /**
     * 增加重试次数
     */
    public void incrementRetry() {
        retryCount++;
    }

    // ==================== 属性管理 ====================

    /**
     * 设置属性
     */
    public void setAttribute(String key, Object value) {
        if (key != null) {
            if (value != null) {
                attributes.put(key, value);
            } else {
                attributes.remove(key);
            }
        }
    }

    /**
     * 获取属性
     */
    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String key) {
        return (T) attributes.get(key);
    }

    /**
     * 获取属性（带默认值）
     */
    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String key, T defaultValue) {
        Object value = attributes.get(key);
        return value != null ? (T) value : defaultValue;
    }

    /**
     * 获取所有属性
     */
    public Map<String, Object> getAttributes() {
        return new ConcurrentHashMap<>(attributes);
    }

    // ==================== 任务设置 ====================

    /**
     * 设置任务
     */
    public void setJob(JobDetail jobDetail, Job job) {
        this.jobDetail = jobDetail;
        this.job = job;
    }

    /**
     * 设置任务
     */
    public void setJob(JobDetail jobDetail) {
        this.jobDetail = jobDetail;
        if (jobDetail != null) {
            this.job = jobDetail.getJobInstance();
        }
    }

    // ==================== 构建器 ====================

    /**
     * 创建构建器
     */
    public static Builder builder(String nodeId) {
        return new Builder(nodeId);
    }

    /**
     * 构建器
     */
    public static class Builder {
        private final String nodeId;
        private String name;
        private String description;
        private int maxRetries = 0;
        private JobDetail jobDetail;
        private Job job;
        private final Set<String> dependencies = new LinkedHashSet<>();
        private final Map<String, Object> attributes = new HashMap<>();

        public Builder(String nodeId) {
            this.nodeId = nodeId;
            this.name = nodeId;
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        public Builder job(JobDetail jobDetail) {
            this.jobDetail = jobDetail;
            return this;
        }

        public Builder job(JobDetail jobDetail, Job job) {
            this.jobDetail = jobDetail;
            this.job = job;
            return this;
        }

        public Builder dependsOn(String... dependencyIds) {
            for (String depId : dependencyIds) {
                this.dependencies.add(depId);
            }
            return this;
        }

        public Builder attribute(String key, Object value) {
            this.attributes.put(key, value);
            return this;
        }

        public DAGNode build() {
            DAGNode node = new DAGNode(nodeId, name, description, maxRetries);
            for (String dep : dependencies) {
                node.addDependency(dep);
            }
            if (jobDetail != null) {
                node.setJob(jobDetail, job);
            }
            node.attributes.putAll(attributes);
            return node;
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DAGNode dagNode = (DAGNode) o;
        return java.util.Objects.equals(nodeId, dagNode.nodeId);
    }

    @Override
    public int hashCode() {
        return java.util.Objects.hash(nodeId);
    }

    @Override
    public String toString() {
        return "DAGNode{" +
                "nodeId='" + nodeId + '\'' +
                ", name='" + name + '\'' +
                ", status=" + status +
                ", dependencies=" + dependencies +
                '}';
    }
}
