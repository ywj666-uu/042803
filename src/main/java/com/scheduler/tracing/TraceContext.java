package com.scheduler.tracing;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 追踪上下文
 * 
 * <p>管理一个完整的追踪链路，包含：</p>
 * <ul>
 *   <li>traceId: 整个追踪链路的唯一标识</li>
 *   <li>spans: 该追踪链路中的所有跨度</li>
 *   <li>attributes: 追踪链路的属性</li>
 *   <li>状态: 追踪链路的状态（进行中、完成、错误）</li>
 * </ul>
 */
public class TraceContext {

    /** 追踪状态 */
    public enum TraceStatus {
        /** 进行中 */
        IN_PROGRESS,
        /** 已完成 */
        COMPLETED,
        /** 错误 */
        ERROR
    }

    /** 追踪ID（整个链路唯一） */
    private final String traceId;

    /** 追踪名称 */
    private final String name;

    /** 追踪状态 */
    private volatile TraceStatus status = TraceStatus.IN_PROGRESS;

    /** 开始时间戳（纳秒） */
    private final long startTimeNanos;

    /** 结束时间戳（纳秒） */
    private volatile long endTimeNanos = 0;

    /** 所有Span */
    private final ConcurrentMap<String, Span> spans = new ConcurrentHashMap<>();

    /** 当前活跃的Span ID */
    private volatile String currentSpanId;

    /** 追踪属性 */
    private final ConcurrentMap<String, Object> attributes = new ConcurrentHashMap<>();

    /** 创建时间 */
    private final long createdAt;

    /**
     * 构造函数
     *
     * @param traceId 追踪ID
     * @param name    追踪名称
     */
    public TraceContext(String traceId, String name) {
        this.traceId = traceId;
        this.name = name;
        this.startTimeNanos = System.nanoTime();
        this.createdAt = System.currentTimeMillis();
    }

    // ==================== 获取器 ====================

    public String getTraceId() {
        return traceId;
    }

    public String getName() {
        return name;
    }

    public TraceStatus getStatus() {
        return status;
    }

    public long getStartTimeNanos() {
        return startTimeNanos;
    }

    public long getEndTimeNanos() {
        return endTimeNanos;
    }

    public long getCreatedAt() {
        return createdAt;
    }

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

    // ==================== Span 管理 ====================

    /**
     * 添加Span
     */
    public void addSpan(Span span) {
        if (span != null) {
            spans.put(span.getSpanId(), span);
            currentSpanId = span.getSpanId();
        }
    }

    /**
     * 获取Span
     */
    public Span getSpan(String spanId) {
        return spans.get(spanId);
    }

    /**
     * 获取当前活跃的Span
     */
    public Span getCurrentSpan() {
        if (currentSpanId != null) {
            return spans.get(currentSpanId);
        }
        return null;
    }

    /**
     * 获取所有Span
     */
    public ConcurrentMap<String, Span> getSpans() {
        return new ConcurrentHashMap<>(spans);
    }

    /**
     * 获取Span数量
     */
    public int getSpanCount() {
        return spans.size();
    }

    // ==================== 状态管理 ====================

    /**
     * 完成追踪
     */
    public void complete() {
        if (status == TraceStatus.IN_PROGRESS) {
            this.endTimeNanos = System.nanoTime();
            this.status = TraceStatus.COMPLETED;
        }
    }

    /**
     * 标记为错误
     */
    public void error(Throwable error) {
        this.endTimeNanos = System.nanoTime();
        this.status = TraceStatus.ERROR;
        setAttribute("error", error != null ? error.getMessage() : "Unknown error");
        if (error != null) {
            setAttribute("error.type", error.getClass().getName());
        }
    }

    /**
     * 检查是否完成
     */
    public boolean isCompleted() {
        return status == TraceStatus.COMPLETED || status == TraceStatus.ERROR;
    }

    /**
     * 检查是否有错误
     */
    public boolean hasError() {
        return status == TraceStatus.ERROR;
    }

    // ==================== 属性管理 ====================

    /**
     * 设置属性
     */
    public void setAttribute(String key, Object value) {
        if (key != null && value != null) {
            attributes.put(key, value);
        }
    }

    /**
     * 获取属性
     */
    public Object getAttribute(String key) {
        return attributes.get(key);
    }

    /**
     * 获取属性（带默认值）
     */
    @SuppressWarnings("unchecked")
    public <T> T getAttribute(String key, T defaultValue) {
        Object value = attributes.get(key);
        if (value != null) {
            try {
                return (T) value;
            } catch (ClassCastException e) {
                // 忽略
            }
        }
        return defaultValue;
    }

    /**
     * 获取所有属性
     */
    public ConcurrentMap<String, Object> getAttributes() {
        return new ConcurrentHashMap<>(attributes);
    }

    // ==================== 输出格式 ====================

    /**
     * 转换为JSON格式
     */
    public String toJson() {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        sb.append("\"traceId\":\"").append(traceId).append("\",");
        sb.append("\"name\":\"").append(name).append("\",");
        sb.append("\"status\":\"").append(status).append("\",");
        sb.append("\"startTimeNanos\":").append(startTimeNanos).append(",");
        sb.append("\"endTimeNanos\":").append(endTimeNanos).append(",");
        sb.append("\"durationNanos\":").append(getDurationNanos()).append(",");
        sb.append("\"spanCount\":").append(spans.size()).append(",");
        
        // 简单的attributes
        sb.append("\"attributes\":{");
        boolean first = true;
        for (java.util.Map.Entry<String, Object> entry : attributes.entrySet()) {
            if (!first) sb.append(",");
            sb.append("\"").append(entry.getKey()).append("\":");
            if (entry.getValue() instanceof Number) {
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
        TraceContext that = (TraceContext) o;
        return Objects.equals(traceId, that.traceId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(traceId);
    }

    @Override
    public String toString() {
        return "TraceContext{" +
                "traceId='" + traceId + '\'' +
                ", name='" + name + '\'' +
                ", status=" + status +
                ", spanCount=" + spans.size() +
                ", duration=" + getDurationMillis() + "ms" +
                '}';
    }
}
