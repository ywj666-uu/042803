package com.scheduler.dag.event;

import com.scheduler.dag.store.DAGRuntimeState;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * DAG事件
 * 
 * <p>表示DAG执行过程中发生的事件，包含事件类型、上下文和相关数据。</p>
 * 
 * <h3>事件设计原则：</h3>
 * <ul>
 *   <li>不可变：事件一旦创建就不可修改</li>
 *   <li>自描述：包含足够的上下文信息</li>
 *   <li>可序列化：支持持久化和网络传输</li>
 *   <li>有序性：包含时间戳和顺序号</li>
 * </ul>
 */
public class DAGEvent implements Serializable, Comparable<DAGEvent> {
    private static final long serialVersionUID = 1L;

    /** 全局事件计数器 */
    private static volatile long globalSequence = 0;

    /** 事件ID */
    private final String eventId;

    /** 事件类型 */
    private final DAGEventType type;

    /** 关联的DAG ID */
    private final String dagId;

    /** 关联的执行ID */
    private final String executionId;

    /** 关联的节点ID */
    private final String nodeId;

    /** 事件时间戳 */
    private final long timestamp;

    /** 事件顺序号（全局递增） */
    private final long sequence;

    /** 事件来源 */
    private final String source;

    /** 事件是否成功 */
    private final boolean success;

    /** 错误信息 */
    private final String errorMessage;

    /** 事件属性 */
    private final Map<String, Object> attributes;

    /** 相关的运行时状态快照 */
    private final DAGRuntimeState.ExecutionStats runtimeStats;

    // ==================== 构造函数 ====================

    private DAGEvent(Builder builder) {
        this.eventId = builder.eventId != null ? builder.eventId : generateEventId();
        this.type = Objects.requireNonNull(builder.type, "Event type cannot be null");
        this.dagId = builder.dagId;
        this.executionId = builder.executionId;
        this.nodeId = builder.nodeId;
        this.timestamp = builder.timestamp > 0 ? builder.timestamp : System.currentTimeMillis();
        this.sequence = nextSequence();
        this.source = builder.source;
        this.success = builder.success;
        this.errorMessage = builder.errorMessage;
        this.attributes = builder.attributes != null ? new HashMap<>(builder.attributes) : new HashMap<>();
        this.runtimeStats = builder.runtimeStats;
    }

    /**
     * 生成事件ID
     */
    private static String generateEventId() {
        return "evt-" + System.currentTimeMillis() + "-" + (long) (Math.random() * 1000000);
    }

    /**
     * 获取下一个顺序号
     */
    private static synchronized long nextSequence() {
        return ++globalSequence;
    }

    // ==================== 便捷工厂方法 ====================

    /**
     * 创建DAG执行开始事件
     */
    public static DAGEvent executionStarted(String dagId, String executionId, String source) {
        return builder(DAGEventType.EXECUTION_STARTED)
            .dagId(dagId)
            .executionId(executionId)
            .source(source)
            .success(true)
            .build();
    }

    /**
     * 创建DAG执行成功事件
     */
    public static DAGEvent executionSucceeded(String dagId, String executionId, String source, 
                                               DAGRuntimeState.ExecutionStats stats) {
        return builder(DAGEventType.EXECUTION_SUCCEEDED)
            .dagId(dagId)
            .executionId(executionId)
            .source(source)
            .success(true)
            .runtimeStats(stats)
            .build();
    }

    /**
     * 创建DAG执行失败事件
     */
    public static DAGEvent executionFailed(String dagId, String executionId, String source, 
                                            String errorMessage, DAGRuntimeState.ExecutionStats stats) {
        return builder(DAGEventType.EXECUTION_FAILED)
            .dagId(dagId)
            .executionId(executionId)
            .source(source)
            .success(false)
            .errorMessage(errorMessage)
            .runtimeStats(stats)
            .build();
    }

    /**
     * 创建节点开始事件
     */
    public static DAGEvent nodeStarted(String dagId, String executionId, String nodeId, String source) {
        return builder(DAGEventType.NODE_STARTED)
            .dagId(dagId)
            .executionId(executionId)
            .nodeId(nodeId)
            .source(source)
            .success(true)
            .build();
    }

    /**
     * 创建节点成功事件
     */
    public static DAGEvent nodeSucceeded(String dagId, String executionId, String nodeId, 
                                          String source, Object result) {
        return builder(DAGEventType.NODE_SUCCEEDED)
            .dagId(dagId)
            .executionId(executionId)
            .nodeId(nodeId)
            .source(source)
            .success(true)
            .attribute("result", result)
            .build();
    }

    /**
     * 创建节点失败事件
     */
    public static DAGEvent nodeFailed(String dagId, String executionId, String nodeId, 
                                       String source, Throwable error) {
        return builder(DAGEventType.NODE_FAILED)
            .dagId(dagId)
            .executionId(executionId)
            .nodeId(nodeId)
            .source(source)
            .success(false)
            .errorMessage(error != null ? error.getMessage() : "Unknown error")
            .attribute("error", error)
            .build();
    }

    /**
     * 创建环检测事件
     */
    public static DAGEvent cycleDetected(String dagId, String fromNode, String toNode, 
                                          String cyclePath, String source) {
        return builder(DAGEventType.CYCLE_DETECTED)
            .dagId(dagId)
            .source(source)
            .success(false)
            .errorMessage("Cycle detected when adding dependency: " + fromNode + " -> " + toNode)
            .attribute("fromNode", fromNode)
            .attribute("toNode", toNode)
            .attribute("cyclePath", cyclePath)
            .build();
    }

    /**
     * 创建依赖添加事件
     */
    public static DAGEvent dependencyAdded(String dagId, String fromNode, String toNode, String source) {
        return builder(DAGEventType.DEPENDENCY_ADDED)
            .dagId(dagId)
            .nodeId(fromNode + "->" + toNode)
            .source(source)
            .success(true)
            .attribute("fromNode", fromNode)
            .attribute("toNode", toNode)
            .build();
    }

    // ==================== 构建器 ====================

    public static Builder builder(DAGEventType type) {
        return new Builder(type);
    }

    public static class Builder {
        private String eventId;
        private final DAGEventType type;
        private String dagId;
        private String executionId;
        private String nodeId;
        private long timestamp;
        private String source;
        private boolean success = true;
        private String errorMessage;
        private Map<String, Object> attributes;
        private DAGRuntimeState.ExecutionStats runtimeStats;

        public Builder(DAGEventType type) {
            this.type = type;
        }

        public Builder eventId(String eventId) {
            this.eventId = eventId;
            return this;
        }

        public Builder dagId(String dagId) {
            this.dagId = dagId;
            return this;
        }

        public Builder executionId(String executionId) {
            this.executionId = executionId;
            return this;
        }

        public Builder nodeId(String nodeId) {
            this.nodeId = nodeId;
            return this;
        }

        public Builder timestamp(long timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder source(String source) {
            this.source = source;
            return this;
        }

        public Builder success(boolean success) {
            this.success = success;
            return this;
        }

        public Builder errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        public Builder attribute(String key, Object value) {
            if (this.attributes == null) {
                this.attributes = new HashMap<>();
            }
            if (key != null && value != null) {
                this.attributes.put(key, value);
            }
            return this;
        }

        public Builder attributes(Map<String, Object> attributes) {
            this.attributes = attributes;
            return this;
        }

        public Builder runtimeStats(DAGRuntimeState.ExecutionStats runtimeStats) {
            this.runtimeStats = runtimeStats;
            return this;
        }

        public DAGEvent build() {
            return new DAGEvent(this);
        }
    }

    // ==================== Getter ====================

    public String getEventId() { return eventId; }
    public DAGEventType getType() { return type; }
    public String getDagId() { return dagId; }
    public String getExecutionId() { return executionId; }
    public String getNodeId() { return nodeId; }
    public long getTimestamp() { return timestamp; }
    public long getSequence() { return sequence; }
    public String getSource() { return source; }
    public boolean isSuccess() { return success; }
    public String getErrorMessage() { return errorMessage; }
    public DAGRuntimeState.ExecutionStats getRuntimeStats() { return runtimeStats; }

    /**
     * 获取事件属性
     */
    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String key) {
        return (T) attributes.get(key);
    }

    /**
     * 获取所有事件属性
     */
    public Map<String, Object> getAttributes() {
        return new HashMap<>(attributes);
    }

    /**
     * 检查事件是否属于某个DAG
     */
    public boolean isForDag(String dagId) {
        return this.dagId != null && this.dagId.equals(dagId);
    }

    /**
     * 检查事件是否属于某个执行
     */
    public boolean isForExecution(String executionId) {
        return this.executionId != null && this.executionId.equals(executionId);
    }

    /**
     * 检查事件是否属于某个节点
     */
    public boolean isForNode(String nodeId) {
        return this.nodeId != null && this.nodeId.equals(nodeId);
    }

    /**
     * 检查是否是节点事件
     */
    public boolean isNodeEvent() {
        return type.name().startsWith("NODE_");
    }

    /**
     * 检查是否是执行事件
     */
    public boolean isExecutionEvent() {
        return type.name().startsWith("EXECUTION_");
    }

    /**
     * 检查是否是失败事件
     */
    public boolean isFailureEvent() {
        return !success || type == DAGEventType.EXECUTION_FAILED || type == DAGEventType.NODE_FAILED;
    }

    // ==================== Comparable ====================

    @Override
    public int compareTo(DAGEvent other) {
        if (other == null) return 1;
        int result = Long.compare(this.sequence, other.sequence);
        if (result != 0) return result;
        return Long.compare(this.timestamp, other.timestamp);
    }

    // ==================== Object ====================

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DAGEvent dagEvent = (DAGEvent) o;
        return Objects.equals(eventId, dagEvent.eventId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId);
    }

    @Override
    public String toString() {
        return "DAGEvent{" +
                "eventId='" + eventId + '\'' +
                ", type=" + type +
                ", dagId='" + dagId + '\'' +
                ", executionId='" + executionId + '\'' +
                ", nodeId='" + nodeId + '\'' +
                ", timestamp=" + timestamp +
                ", success=" + success +
                (errorMessage != null ? ", error='" + errorMessage + '\'' : "") +
                '}';
    }
}
