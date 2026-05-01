package com.scheduler.audit;

import java.util.List;
import java.util.Map;

/**
 * 审计日志存储接口
 * 
 * <p>定义审计日志的持久化操作，支持SPI扩展：</p>
 * <ul>
 *   <li>内存存储：MemoryAuditLogStore</li>
 *   <li>数据库存储：可通过实现此接口扩展</li>
 *   <li>文件存储：可通过实现此接口扩展</li>
 * </ul>
 */
public interface AuditLogStore {

    /**
     * 初始化存储
     *
     * @param config 配置
     */
    default void initialize(Map<String, Object> config) {}

    /**
     * 存储审计日志
     *
     * @param entry 审计日志条目
     * @return 是否成功
     */
    boolean store(AuditLogEntry entry);

    /**
     * 批量存储审计日志
     *
     * @param entries 审计日志条目列表
     * @return 成功存储的数量
     */
    default int storeBatch(List<AuditLogEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            return 0;
        }
        int count = 0;
        for (AuditLogEntry entry : entries) {
            if (store(entry)) {
                count++;
            }
        }
        return count;
    }

    /**
     * 按ID获取审计日志
     *
     * @param id 日志ID
     * @return 审计日志条目（不存在则返回null）
     */
    AuditLogEntry getById(String id);

    /**
     * 按租户查询审计日志
     *
     * @param tenantId 租户ID
     * @param limit    最大返回数量
     * @return 审计日志列表
     */
    List<AuditLogEntry> getByTenant(String tenantId, int limit);

    /**
     * 按类型查询审计日志
     *
     * @param type  日志类型
     * @param limit 最大返回数量
     * @return 审计日志列表
     */
    List<AuditLogEntry> getByType(AuditLogType type, int limit);

    /**
     * 按级别查询审计日志
     *
     * @param level  最低级别
     * @param limit  最大返回数量
     * @return 审计日志列表
     */
    List<AuditLogEntry> getByLevel(AuditLogLevel level, int limit);

    /**
     * 按用户查询审计日志
     *
     * @param userId 用户ID
     * @param limit  最大返回数量
     * @return 审计日志列表
     */
    List<AuditLogEntry> getByUser(String userId, int limit);

    /**
     * 按时间范围查询审计日志
     *
     * @param startTime 开始时间戳
     * @param endTime   结束时间戳
     * @param limit     最大返回数量
     * @return 审计日志列表
     */
    List<AuditLogEntry> getByTimeRange(long startTime, long endTime, int limit);

    /**
     * 综合查询审计日志
     *
     * @param query 查询条件
     * @return 审计日志列表
     */
    default List<AuditLogEntry> query(Query query) {
        return List.of();
    }

    /**
     * 统计日志数量
     *
     * @param query 查询条件（可为null）
     * @return 日志数量
     */
    long count(Query query);

    /**
     * 清理旧日志
     *
     * @param beforeTime 清理此时间之前的日志
     * @return 清理的数量
     */
    long purge(long beforeTime);

    /**
     * 关闭存储
     */
    default void close() {}

    /**
     * 查询条件
     */
    class Query {
        private String tenantId;
        private String userId;
        private AuditLogType type;
        private AuditLogLevel minLevel;
        private Long startTime;
        private Long endTime;
        private String objectId;
        private String objectType;
        private Boolean success;
        private int limit = 100;
        private int offset = 0;
        private boolean orderByTimeDesc = true;

        public Query tenantId(String tenantId) { this.tenantId = tenantId; return this; }
        public Query userId(String userId) { this.userId = userId; return this; }
        public Query type(AuditLogType type) { this.type = type; return this; }
        public Query minLevel(AuditLogLevel minLevel) { this.minLevel = minLevel; return this; }
        public Query startTime(Long startTime) { this.startTime = startTime; return this; }
        public Query endTime(Long endTime) { this.endTime = endTime; return this; }
        public Query objectId(String objectId) { this.objectId = objectId; return this; }
        public Query objectType(String objectType) { this.objectType = objectType; return this; }
        public Query success(Boolean success) { this.success = success; return this; }
        public Query limit(int limit) { this.limit = limit; return this; }
        public Query offset(int offset) { this.offset = offset; return this; }
        public Query orderByTimeDesc(boolean orderByTimeDesc) { 
            this.orderByTimeDesc = orderByTimeDesc; 
            return this; 
        }

        public String getTenantId() { return tenantId; }
        public String getUserId() { return userId; }
        public AuditLogType getType() { return type; }
        public AuditLogLevel getMinLevel() { return minLevel; }
        public Long getStartTime() { return startTime; }
        public Long getEndTime() { return endTime; }
        public String getObjectId() { return objectId; }
        public String getObjectType() { return objectType; }
        public Boolean getSuccess() { return success; }
        public int getLimit() { return limit; }
        public int getOffset() { return offset; }
        public boolean isOrderByTimeDesc() { return orderByTimeDesc; }
    }
}
