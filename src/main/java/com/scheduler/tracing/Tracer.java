package com.scheduler.tracing;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 追踪器（Tracer）
 * 
 * <p>管理整个追踪系统，负责：</p>
 * <ul>
 *   <li>创建和管理TraceContext</li>
 *   <li>创建和管理Span</li>
 *   <li>处理Span之间的父子关系</li>
 *   <li>线程本地存储当前追踪上下文</li>
 * </ul>
 * 
 * <p>使用示例：</p>
 * <pre>
 * // 创建追踪
 * TraceContext trace = tracer.startTrace("task-execution");
 * 
 * // 创建Span
 * try (Span span = tracer.startSpan("execute-task")) {
 *     span.setTaskName("my-task");
 *     // 执行任务
 *     span.setStatusOk();
 * } // 自动结束
 * 
 * // 结束追踪
 * tracer.endTrace();
 * </pre>
 */
public class Tracer {
    private static final Logger logger = LoggerFactory.getLogger(Tracer.class);

    /** 追踪器名称 */
    private final String name;

    /** 是否启用 */
    private volatile boolean enabled = true;

    /** 所有追踪上下文 */
    private final ConcurrentMap<String, TraceContext> traces = new ConcurrentHashMap<>();

    /** 线程本地存储当前追踪上下文 */
    private final ThreadLocal<TraceContext> currentTrace = new ThreadLocal<>();

    /** 线程本地存储当前Span */
    private final ThreadLocal<Span> currentSpan = new ThreadLocal<>();

    /** 最大追踪记录数（防止内存泄漏） */
    private final int maxTraces;

    /** 追踪ID生成器 */
    private final TraceIdGenerator idGenerator;

    /**
     * 追踪ID生成器
     */
    @FunctionalInterface
    public interface TraceIdGenerator {
        String generate();
    }

    /**
     * 默认ID生成器（UUID）
     */
    public static final TraceIdGenerator DEFAULT_ID_GENERATOR = 
        () -> UUID.randomUUID().toString().replace("-", "");

    /**
     * 构造函数
     *
     * @param name 追踪器名称
     */
    public Tracer(String name) {
        this(name, 10000, DEFAULT_ID_GENERATOR);
    }

    /**
     * 构造函数
     *
     * @param name       追踪器名称
     * @param maxTraces  最大追踪记录数
     */
    public Tracer(String name, int maxTraces) {
        this(name, maxTraces, DEFAULT_ID_GENERATOR);
    }

    /**
     * 构造函数
     *
     * @param name         追踪器名称
     * @param maxTraces    最大追踪记录数
     * @param idGenerator  ID生成器
     */
    public Tracer(String name, int maxTraces, TraceIdGenerator idGenerator) {
        this.name = name;
        this.maxTraces = maxTraces;
        this.idGenerator = idGenerator;
        logger.info("Tracer '{}' initialized with maxTraces={}", name, maxTraces);
    }

    // ==================== 追踪管理 ====================

    /**
     * 开始一个新的追踪
     *
     * @param traceName 追踪名称
     * @return 追踪上下文
     */
    public TraceContext startTrace(String traceName) {
        return startTrace(traceName, null);
    }

    /**
     * 开始一个新的追踪（带指定traceId）
     *
     * @param traceName 追踪名称
     * @param traceId   追踪ID（可为null，自动生成）
     * @return 追踪上下文
     */
    public TraceContext startTrace(String traceName, String traceId) {
        if (!enabled) {
            return null;
        }

        // 检查是否超过最大追踪数
        if (traces.size() >= maxTraces) {
            logger.warn("Max traces ({}) reached, cleaning up old traces", maxTraces);
            cleanupOldTraces();
        }

        // 生成或使用指定的traceId
        String actualTraceId = traceId != null ? traceId : idGenerator.generate();

        // 创建追踪上下文
        TraceContext trace = new TraceContext(actualTraceId, traceName);
        traces.put(actualTraceId, trace);

        // 设置为当前追踪
        currentTrace.set(trace);

        if (logger.isDebugEnabled()) {
            logger.debug("Started trace: {} (traceId={})", traceName, actualTraceId);
        }

        return trace;
    }

    /**
     * 结束当前追踪
     */
    public void endTrace() {
        TraceContext trace = currentTrace.get();
        if (trace != null) {
            trace.complete();
            currentTrace.remove();
            currentSpan.remove();
            
            if (logger.isDebugEnabled()) {
                logger.debug("Ended trace: {} (traceId={}), duration={}ms, spans={}",
                    trace.getName(), trace.getTraceId(),
                    trace.getDurationMillis(), trace.getSpanCount());
            }
        }
    }

    /**
     * 结束指定追踪
     */
    public void endTrace(String traceId) {
        TraceContext trace = traces.get(traceId);
        if (trace != null && !trace.isCompleted()) {
            trace.complete();
        }
    }

    /**
     * 标记追踪为错误
     */
    public void errorTrace(Throwable error) {
        TraceContext trace = currentTrace.get();
        if (trace != null) {
            trace.error(error);
        }
    }

    /**
     * 获取当前追踪
     */
    public TraceContext getCurrentTrace() {
        return currentTrace.get();
    }

    /**
     * 获取指定追踪
     */
    public TraceContext getTrace(String traceId) {
        return traces.get(traceId);
    }

    /**
     * 设置当前追踪（用于跨线程传递）
     */
    public void setCurrentTrace(TraceContext trace) {
        currentTrace.set(trace);
    }

    /**
     * 清除当前追踪
     */
    public void clearCurrentTrace() {
        currentTrace.remove();
        currentSpan.remove();
    }

    // ==================== Span 管理 ====================

    /**
     * 开始一个新的Span（根Span）
     *
     * @param spanName Span名称
     * @return Span实例
     */
    public Span startSpan(String spanName) {
        return startSpan(spanName, null);
    }

    /**
     * 开始一个新的Span（带父Span）
     *
     * @param spanName   Span名称
     * @param parentSpan 父Span（可为null）
     * @return Span实例
     */
    public Span startSpan(String spanName, Span parentSpan) {
        if (!enabled) {
            return null;
        }

        TraceContext trace = currentTrace.get();
        if (trace == null) {
            // 自动创建一个追踪
            trace = startTrace("auto-" + spanName);
        }

        // 生成Span ID
        String spanId = generateSpanId();
        
        // 确定父Span ID
        String parentSpanId = null;
        if (parentSpan != null) {
            parentSpanId = parentSpan.getSpanId();
        } else {
            Span current = currentSpan.get();
            if (current != null) {
                parentSpanId = current.getSpanId();
            }
        }

        // 创建Span
        Span span = new Span(spanId, trace.getTraceId(), parentSpanId, spanName);
        
        // 添加到追踪
        trace.addSpan(span);
        
        // 设置为当前Span
        currentSpan.set(span);

        if (logger.isDebugEnabled()) {
            logger.debug("Started span: {} (spanId={}, traceId={}, parent={})",
                spanName, spanId, trace.getTraceId(), parentSpanId);
        }

        return span;
    }

    /**
     * 开始一个子Span
     */
    public Span startChildSpan(String spanName) {
        Span parent = currentSpan.get();
        return startSpan(spanName, parent);
    }

    /**
     * 结束当前Span
     */
    public void endSpan() {
        Span span = currentSpan.get();
        if (span != null && !span.isEnded()) {
            span.end();
        }
    }

    /**
     * 获取当前Span
     */
    public Span getCurrentSpan() {
        return currentSpan.get();
    }

    /**
     * 设置当前Span（用于跨线程传递）
     */
    public void setCurrentSpan(Span span) {
        currentSpan.set(span);
    }

    // ==================== 便捷方法 ====================

    /**
     * 在追踪中执行任务
     */
    public <T> T trace(String traceName, Traceable<T> task) {
        TraceContext trace = startTrace(traceName);
        try (Span span = startSpan(traceName)) {
            return task.execute(trace, span);
        } catch (Throwable e) {
            span.setStatusError(e);
            errorTrace(e);
            throw e;
        } finally {
            endTrace();
        }
    }

    /**
     * 在Span中执行任务
     */
    public <T> T span(String spanName, SpanTask<T> task) {
        try (Span span = startSpan(spanName)) {
            return task.execute(span);
        }
    }

    // ==================== 清理 ====================

    /**
     * 清理旧的追踪
     */
    private void cleanupOldTraces() {
        // 保留最近的一半，移除已完成且较老的
        int removeCount = maxTraces / 2;
        traces.entrySet().stream()
            .filter(e -> e.getValue().isCompleted())
            .sorted((a, b) -> Long.compare(
                a.getValue().getCreatedAt(), 
                b.getValue().getCreatedAt()))
            .limit(removeCount)
            .forEach(e -> traces.remove(e.getKey()));
    }

    /**
     * 清除所有已完成的追踪
     */
    public void clearCompletedTraces() {
        traces.entrySet().removeIf(e -> e.getValue().isCompleted());
    }

    /**
     * 清除所有追踪
     */
    public void clearAll() {
        traces.clear();
        currentTrace.remove();
        currentSpan.remove();
    }

    // ==================== 状态管理 ====================

    /**
     * 启用追踪
     */
    public void enable() {
        this.enabled = true;
        logger.info("Tracer '{}' enabled", name);
    }

    /**
     * 禁用追踪
     */
    public void disable() {
        this.enabled = false;
        logger.info("Tracer '{}' disabled", name);
    }

    public boolean isEnabled() {
        return enabled;
    }

    public String getName() {
        return name;
    }

    public int getTraceCount() {
        return traces.size();
    }

    // ==================== 辅助方法 ====================

    /**
     * 生成Span ID（8字符）
     */
    private String generateSpanId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 16);
    }

    // ==================== 函数式接口 ====================

    @FunctionalInterface
    public interface Traceable<T> {
        T execute(TraceContext trace, Span span) throws Exception;
    }

    @FunctionalInterface
    public interface SpanTask<T> {
        T execute(Span span) throws Exception;
    }
}
