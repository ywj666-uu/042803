package com.scheduler.dag.event;

import java.util.EnumSet;

/**
 * DAG事件监听器
 * 
 * <p>定义监听DAG事件的接口，支持按类型过滤。</p>
 */
@FunctionalInterface
public interface DAGEventListener {

    /**
     * 处理事件
     */
    void onEvent(DAGEvent event);

    /**
     * 获取感兴趣的事件类型集合
     * 
     * <p>返回null或空集合表示监听所有事件。</p>
     */
    default EnumSet<DAGEventType> getInterestTypes() {
        return null;
    }

    /**
     * 检查是否对某个事件感兴趣
     */
    default boolean isInterested(DAGEvent event) {
        if (event == null) return false;
        EnumSet<DAGEventType> types = getInterestTypes();
        if (types == null || types.isEmpty()) {
            return true;
        }
        return types.contains(event.getType());
    }

    /**
     * 获取监听器名称（用于日志和调试）
     */
    default String getName() {
        return getClass().getSimpleName();
    }

    /**
     * 是否异步执行
     * 
     * <p>返回true表示事件处理应该在异步线程中执行。</p>
     */
    default boolean isAsync() {
        return false;
    }
}
