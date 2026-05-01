package com.scheduler.tracing;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 追踪跨度（Span）
 * 
 * <p>Span是追踪的基本单元，表示一个单独的操作，包含：</p>
 * <ul>
 *   <li>spanId: 当前Span的唯一标识</li>
 *   <li>parentSpanId: 父Span ID（如果是根Span则为null）</li>
 *   <li>name: Span名称（操作名称）</li>
 *   <li>timestamps: 开始和结束时间</li>
 *   <li>tags: 标签（键值对）</li>
 *   <li>logs: 日志事件</li>
 *   <li>status: 状态</li>
 * </ul>
 * 
 * <p>参考OpenTelemetry的Span设计：</p>
 * <pre>
 * ┌─────────────────────────────────────────────────────┐
 * │                    Trace (traceId)                    │
 * │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │
 * │  │ Span A      │──▶│ Span B      │──▶│ Span C      │ │
 * │  │ (root)      │  │ (child)     │  │ (child)     │ │
 * │  └─────────────┘  └─────────────┘  └─────────────┘ │
 * └─────────────────────────────────────────────────────┘
 * </pre>
 */
public class Span implements AutoCloseable {

    /** Span状态 */
    public enum SpanStatus {
        /** 未设置 */
        UNSET,
        /** 成功 */
        OK,
        /** 错误 */
        ERROR
    }

    /** 日志事件 */
    public static class LogEvent {
        private final long timestampNanos;
        private final String name;
        private final ConcurrentMap<String, Object> attributes;

        public LogEvent(long timestampNanos, String name) {
            this.timestampNanos = timestampNanos;
            this.name = name;
            this.attributes = new ConcurrentHashMap<>();
        }

        public LogEvent setAttribute(String key, Object value) {
            if (key != null && value != null) {
                attributes.put(key, value);
            }
            return this;
        }

        public long getTimestampNanos() { return timestampNanos; }
        public String getName() { return name; }
        public ConcurrentMap<String, Object> getAttributes() { return attributes; }
    }

    // ==================== 核心字段 ====================

    /** Span ID */
    private final String spanId;

    /** 追踪ID */
    private final String traceId;

    /** 父Span ID（根Span为null） */
    private final String parentSpanId;

    /** Span名称 */
    private final String name;

    /** 开始时间（纳秒） */
    private final long startTimeNanos;

    /** 结束时间（纳秒） */
    private volatile long endTimeNanos = 0;

    /** 状态 */
    private volatile SpanStatus status = SpanStatus.UNSET;

    /** 状态描述 */
    private volatile String statusDescription;

    /** 标签（键值对） */
    private final ConcurrentMap<String, Object> tags = new ConcurrentHashMap<>();

    /** 日志事件 */
    private final ConcurrentMap<Long, LogEvent> logs = new ConcurrentHashMap<>();

    /** 是否是根Span */
    private final boolean root;

    /** 创建时间 */
    private final long createdAt;

    // ==================== 构造函数 ====================

    /**
     * 构造函数
     *
     * @param spanId        Span ID
     * @param traceId       追踪ID
     * @param parentSpanId  父Span ID（可为null）
     * @param name          Span名称
     */
    public Span(String spanId, String traceId, String parentSpanId, String name) {
        this.spanId = spanId;
        this.traceId = traceId;
        this.parentSpanId = parentSpanId;
        this.name = name;
        this.startTimeNanos = System.nanoTime();
        this.root = parentSpanId == null;
        this.createdAt = System.currentTimeMillis();
    }

    // ==================== 获取器 ====================

    public String getSpanId() { return spanId; }
    public String getTraceId() { return traceId; }
    public String getParentSpanId() { return parentSpanId; }
    public String getName() { return name; }
    public long getStartTimeNanos() { return startTimeNanos; }
    public long getEndTimeNanos() { return endTimeNanos; }
    public SpanStatus getStatus() { return status; }
    public String getStatusDescription() { return statusDescription; }
    public boolean isRoot() { return root; }
    public long getCreatedAt() { return createdAt; }

    /**
     * 获取持续时间（纳秒）
     */
    public long getDurationNanos() {
        if (endTimeNanos == 0) {
            return System.nanoTime() - startTimeNanos;
        }
        return endTimeNanos - startTimeNanos;
    }

    /**
     * 获取持续时间（毫秒）
     */
    public long getDurationMillis() {
        return getDurationNanos() / 1_000_000;
    }

    /**
     * 检查是否已结束
     */
    public boolean isEnded() {
        return endTimeNanos > 0;
    }

    // ==================== 状态管理 ====================

    /**
     * 设置状态为成功
     */
    public Span setStatusOk() {
        return setStatus(SpanStatus.OK, null);
    }

    /**
     * 设置状态为错误
     */
    public Span setStatusError(String description) {
        return setStatus(SpanStatus.ERROR, description);
    }

    /**
     * 设置状态为错误（带异常）
     */
    public Span setStatusError(Throwable error) {
        String description = error != null ? error.getMessage() : "Unknown error";
        setStatus(SpanStatus.ERROR, description);
        recordException(error);
        return this;
    }

    /**
     * 设置状态
     */
    public Span setStatus(SpanStatus status, String description) {
        this.status = status;
        this.statusDescription = description;
        return this;
    }

    /**
     * 结束Span
     */
    public Span end() {
        if (!isEnded()) {
            this.endTimeNanos = System.nanoTime();
            if (status == SpanStatus.UNSET) {
                status = SpanStatus.OK;
            }
        }
        return this;
    }

    /**
     * 结束Span（带状态）
     */
    public Span end(SpanStatus status) {
        setStatus(status, null);
        return end();
    }

    // ==================== 标签管理 ====================

    /**
     * 设置标签
     */
    public Span setTag(String key, String value) {
        if (key != null && value != null) {
            tags.put(key, value);
        }
        return this;
    }

    /**
     * 设置标签（长整型）
     */
    public Span setTag(String key, long value) {
        if (key != null) {
            tags.put(key, value);
        }
        return this;
    }

    /**
     * 设置标签（双精度浮点）
     */
    public Span setTag(String key, double value) {
        if (key != null) {
            tags.put(key, value);
        }
        return this;
    }

    /**
     * 设置标签（布尔型）
     */
    public Span setTag(String key, boolean value) {
        if (key != null) {
            tags.put(key, value);
        }
        return this;
    }

    /**
     * 获取标签
     */
    public Object getTag(String key) {
        return tags.get(key);
    }

    /**
     * 获取所有标签
     */
    public ConcurrentMap<String, Object> getTags() {
        return new ConcurrentHashMap<>(tags);
    }

    /**
     * 移除标签
     */
    public Span removeTag(String key) {
        if (key != null) {
            tags.remove(key);
        }
        return this;
    }

    // ==================== 日志管理 ====================

    /**
     * 记录日志事件
     */
    public Span log(String eventName) {
        long now = System.nanoTime();
        logs.put(now, new LogEvent(now, eventName));
        return this;
    }

    /**
     * 记录日志事件（带属性）
     */
    public Span log(String eventName, String key, Object value) {
        long now = System.nanoTime();
        LogEvent event = new LogEvent(now, eventName);
        event.setAttribute(key, value);
        logs.put(now, event);
        return this;
    }

    /**
     * 记录异常
     */
    public Span recordException(Throwable error) {
        if (error != null) {
            log("exception", "exception.message", error.getMessage());
            setTag("exception.type", error.getClass().getName());
            if (error.getStackTrace() != null && error.getStackTrace().length > 0) {
                StackTraceElement first = error.getStackTrace()[0];
                setTag("exception.stacktrace", 
                    first.getClassName() + "." + first.getMethodName() + 
                    "(" + first.getFileName() + ":" + first.getLineNumber() + ")");
            }
        }
        return this;
    }

    /**
     * 获取所有日志事件
     */
    public ConcurrentMap<Long, LogEvent> getLogs() {
        return new ConcurrentHashMap<>(logs);
    }

    // ==================== 便捷标签（参考OpenTelemetry规范） ====================

    /**
     * 设置任务名称
     */
    public Span setTaskName(String taskName) {
        return setTag("task.name", taskName);
    }

    /**
     * 设置任务分组
     */
    public Span setTaskGroup(String taskGroup) {
        return setTag("task.group", taskGroup);
    }

    /**
     * 设置任务ID
     */
    public Span setTaskId(String taskId) {
        return setTag("task.id", taskId);
    }

    /**
     * 设置执行线程名
     */
    public Span setThreadName(String threadName) {
        return setTag("thread.name", threadName);
    }

    /**
     * 设置执行线程ID
     */
    public Span setThreadId(long threadId) {
        return setTag("thread.id", threadId);
    }

    /**
     * 设置调度器名称
     */
    public Span setSchedulerName(String schedulerName) {
        return setTag("scheduler.name", schedulerName);
    }

    /**
     * 设置重试次数
     */
    public Span setRetryCount(int retryCount) {
        return setTag("retry.count", retryCount);
    }

    /**
     * 设置超时时间
     */
    public Span setTimeoutMs(long timeoutMs) {
        return setTag("timeout.ms", timeoutMs);
    }

    // ==================== AutoCloseable ====================

    /**
     * try-with-resources 自动结束
     */
    @Override
    public void close() {
        if (!isEnded()) {
            // 如果状态还未设置，根据是否有异常标签判断
            if (tags.containsKey("exception.type")) {
                setStatus(SpanStatus.ERROR, "Exception recorded");
            } else if (status == SpanStatus.UNSET) {
                setStatus(SpanStatus.OK, null);
            }
            end();
        }
    }

    // ==================== 输出格式 ====================

    /**
     * 转换为JSON格式
     */
    public String toJson() {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        sb.append("\"spanId\":\"").append(spanId).append("\",");
        sb.append("\"traceId\":\"").append(traceId).append("\",");
        if (parentSpanId != null) {
            sb.append("\"parentSpanId\":\"").append(parentSpanId).append("\",");
        }
        sb.append("\"name\":\"").append(name).append("\",");
        sb.append("\"startTimeNanos\":").append(startTimeNanos).append(",");
        sb.append("\"endTimeNanos\":").append(endTimeNanos).append(",");
        sb.append("\"durationNanos\":").append(getDurationNanos()).append(",");
        sb.append("\"status\":\"").append(status).append("\",");
        if (statusDescription != null) {
            sb.append("\"statusDescription\":\"").append(statusDescription).append("\",");
        }
        sb.append("\"root\":").append(root).append(",");
        
        // 简单的tags
        sb.append("\"tags\":{");
        boolean first = true;
        for (java.util.Map.Entry<String, Object> entry : tags.entrySet()) {
            if (!first) sb.append(",");
            sb.append("\"").append(entry.getKey()).append("\":");
            if (entry.getValue() instanceof Number) {
                sb.append(entry.getValue());
            } else if (entry.getValue() instanceof Boolean) {
                sb.append(entry.getValue());
            } else {
                sb.append("\"").append(entry.getValue()).append("\"");
            }
            first = false;
        }
        sb.append("}");
        
        sb.append("}");
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Span span = (Span) o;
        return Objects.equals(spanId, span.spanId) && Objects.equals(traceId, span.traceId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(spanId, traceId);
    }

    @Override
    public String toString() {
        return "Span{" +
                "spanId='" + spanId + '\'' +
                ", traceId='" + traceId + '\'' +
                ", name='" + name + '\'' +
                ", status=" + status +
                ", duration=" + getDurationMillis() + "ms" +
                '}';
    }
}
