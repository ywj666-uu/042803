package com.scheduler.dag.event;

/**
 * DAG事件类型
 * 
 * <p>定义DAG执行过程中可能发生的所有事件类型。</p>
 */
public enum DAGEventType {

    // ==================== DAG定义事件 ====================

    /** DAG定义已创建 */
    DEFINITION_CREATED,
    /** DAG定义已更新 */
    DEFINITION_UPDATED,
    /** DAG定义已删除 */
    DEFINITION_DELETED,

    // ==================== DAG执行事件 ====================

    /** DAG执行已创建 */
    EXECUTION_CREATED,
    /** DAG执行已启动 */
    EXECUTION_STARTED,
    /** DAG执行已完成（成功） */
    EXECUTION_SUCCEEDED,
    /** DAG执行已失败 */
    EXECUTION_FAILED,
    /** DAG执行已取消 */
    EXECUTION_CANCELLED,
    /** DAG执行已暂停 */
    EXECUTION_PAUSED,
    /** DAG执行已恢复 */
    EXECUTION_RESUMED,

    // ==================== 节点事件 ====================

    /** 节点已就绪 */
    NODE_READY,
    /** 节点执行已开始 */
    NODE_STARTED,
    /** 节点执行已重试 */
    NODE_RETRIED,
    /** 节点执行已成功 */
    NODE_SUCCEEDED,
    /** 节点执行已失败 */
    NODE_FAILED,
    /** 节点已跳过 */
    NODE_SKIPPED,
    /** 节点已取消 */
    NODE_CANCELLED,

    // ==================== 依赖事件 ====================

    /** 依赖关系已添加 */
    DEPENDENCY_ADDED,
    /** 依赖关系已移除 */
    DEPENDENCY_REMOVED,
    /** 依赖已满足 */
    DEPENDENCY_SATISFIED,

    // ==================== 状态持久化事件 ====================

    /** 状态已保存 */
    STATE_SAVED,
    /** 状态已恢复 */
    STATE_RESTORED,
    /** 快照已创建 */
    SNAPSHOT_CREATED,

    // ==================== 异常事件 ====================

    /** 检测到环 */
    CYCLE_DETECTED,
    /** 超时 */
    TIMEOUT,
    /** 资源不足 */
    RESOURCE_EXHAUSTED,

    // ==================== 系统事件 ====================

    /** 调度器启动 */
    SCHEDULER_STARTED,
    /** 调度器停止 */
    SCHEDULER_STOPPED,
    /** 健康检查 */
    HEALTH_CHECK
}
