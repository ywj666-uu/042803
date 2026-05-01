package com.scheduler.audit;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 审计日志条目
 * 
 * <p>记录一个完整的审计事件，包含：</p>
 * <ul>
 *   <li>基础信息：ID、时间戳、类型、级别</li>
 *   <li>租户信息：租户ID</li>
 *   <li>用户信息：用户ID、用户名</li>
 *   <li>操作信息：操作对象、操作描述</li>
 *   <li>请求信息：请求ID、IP地址、User-Agent</li>
 *   <li>结果信息：是否成功、错误消息</li>
 *   <li>上下文信息：自定义属性</li>
 * </ul>
 */
public class AuditLogEntry {

    /** 日志ID */
    private final String id;

    /** 时间戳 */
    private final long timestamp;

    /** 日志类型 */
    private final AuditLogType type;

    /** 日志级别 */
    private final AuditLogLevel level;

    /** 租户ID */
    private final String tenantId;

    /** 用户ID */
    private final String userId;

    /** 用户名 */
    private final String userName;

    /** 操作对象ID */
    private final String objectId;

    /** 操作对象类型 */
    private final String objectType;

    /** 操作描述 */
    private final String description;

    /** 请求ID */
    private final String requestId;

    /** 客户端IP */
    private final String clientIp;

    /** User-Agent */
    private final String userAgent;

    /** 是否成功 */
    private final boolean success;

    /** 错误消息 */
    private final String errorMessage;

    /** 执行耗时（毫秒） */
    private final long durationMs;

    /** 自定义属性 */
    private final Map<String, Object> attributes;

    /**
     * 构造函数
     */
    private AuditLogEntry(Builder builder) {
        this.id = builder.id != null ? builder.id : generateId();
        this.timestamp = builder.timestamp > 0 ? builder.timestamp : System.currentTimeMillis();
        this.type = builder.type != null ? builder.type : AuditLogType.UNKNOWN;
        this.level = builder.level != null ? builder.level : AuditLogLevel.INFO;
        this.tenantId = builder.tenantId;
        this.userId = builder.userId;
        this.userName = builder.userName;
        this.objectId = builder.objectId;
        this.objectType = builder.objectType;
        this.description = builder.description;
        this.requestId = builder.requestId;
        this.clientIp = builder.clientIp;
        this.userAgent = builder.userAgent;
        this.success = builder.success;
        this.errorMessage = builder.errorMessage;
        this.durationMs = builder.durationMs;
        this.attributes = builder.attributes != null ? 
            new LinkedHashMap<>(builder.attributes) : new LinkedHashMap<>();
    }

    /**
     * 生成ID
     */
    private static String generateId() {
        return "audit_" + System.currentTimeMillis() + "_" + 
               java.util.UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    // ==================== Getter ====================

    public String getId() { return id; }
    public long getTimestamp() { return timestamp; }
    public AuditLogType getType() { return type; }
    public AuditLogLevel getLevel() { return level; }
    public String getTenantId() { return tenantId; }
    public String getUserId() { return userId; }
    public String getUserName() { return userName; }
    public String getObjectId() { return objectId; }
    public String getObjectType() { return objectType; }
    public String getDescription() { return description; }
    public String getRequestId() { return requestId; }
    public String getClientIp() { return clientIp; }
    public String getUserAgent() { return userAgent; }
    public boolean isSuccess() { return success; }
    public String getErrorMessage() { return errorMessage; }
    public long getDurationMs() { return durationMs; }
    public Map<String, Object> getAttributes() { return new LinkedHashMap<>(attributes); }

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
     * 检查是否是安全事件
     */
    public boolean isSecurityEvent() {
        return type.isSecurityEvent() || level == AuditLogLevel.CRITICAL;
    }

    /**
     * 检查是否是严重事件
     */
    public boolean isSevere() {
        return level.isSevere();
    }

    // ==================== 构建器 ====================

    /**
     * 创建构建器
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 创建构建器（带类型）
     */
    public static Builder builder(AuditLogType type) {
        return new Builder().type(type);
    }

    /**
     * 构建器
     */
    public static class Builder {
        private String id;
        private long timestamp;
        private AuditLogType type;
        private AuditLogLevel level;
        private String tenantId;
        private String userId;
        private String userName;
        private String objectId;
        private String objectType;
        private String description;
        private String requestId;
        private String clientIp;
        private String userAgent;
        private boolean success = true;
        private String errorMessage;
        private long durationMs;
        private Map<String, Object> attributes;

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder timestamp(long timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder type(AuditLogType type) {
            this.type = type;
            return this;
        }

        public Builder level(AuditLogLevel level) {
            this.level = level;
            return this;
        }

        public Builder tenantId(String tenantId) {
            this.tenantId = tenantId;
            return this;
        }

        public Builder userId(String userId) {
            this.userId = userId;
            return this;
        }

        public Builder userName(String userName) {
            this.userName = userName;
            return this;
        }

        public Builder objectId(String objectId) {
            this.objectId = objectId;
            return this;
        }

        public Builder objectType(String objectType) {
            this.objectType = objectType;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder requestId(String requestId) {
            this.requestId = requestId;
            return this;
        }

        public Builder clientIp(String clientIp) {
            this.clientIp = clientIp;
            return this;
        }

        public Builder userAgent(String userAgent) {
            this.userAgent = userAgent;
            return this;
        }

        public Builder success(boolean success) {
            this.success = success;
            return this;
        }

        public Builder failure(String errorMessage) {
            this.success = false;
            this.errorMessage = errorMessage;
            return this;
        }

        public Builder errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            return this;
        }

        public Builder durationMs(long durationMs) {
            this.durationMs = durationMs;
            return this;
        }

        public Builder attribute(String key, Object value) {
            if (attributes == null) {
                attributes = new LinkedHashMap<>();
            }
            attributes.put(key, value);
            return this;
        }

        public Builder attributes(Map<String, Object> attributes) {
            this.attributes = attributes;
            return this;
        }

        public AuditLogEntry build() {
            return new AuditLogEntry(this);
        }
    }

    // ==================== 转换方法 ====================

    /**
     * 转换为Map
     */
    public Map<String, Object> toMap() {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("id", id);
        map.put("timestamp", timestamp);
        map.put("type", type.name());
        map.put("typeCategory", type.getCategory());
        map.put("typeAction", type.getAction());
        map.put("level", level.name());
        map.put("levelValue", level.getValue());
        
        if (tenantId != null) map.put("tenantId", tenantId);
        if (userId != null) map.put("userId", userId);
        if (userName != null) map.put("userName", userName);
        if (objectId != null) map.put("objectId", objectId);
        if (objectType != null) map.put("objectType", objectType);
        if (description != null) map.put("description", description);
        if (requestId != null) map.put("requestId", requestId);
        if (clientIp != null) map.put("clientIp", clientIp);
        if (userAgent != null) map.put("userAgent", userAgent);
        
        map.put("success", success);
        if (errorMessage != null) map.put("errorMessage", errorMessage);
        map.put("durationMs", durationMs);
        
        if (!attributes.isEmpty()) {
            map.put("attributes", new LinkedHashMap<>(attributes));
        }
        
        return map;
    }

    /**
     * 转换为JSON字符串（简单格式）
     */
    public String toJson() {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        sb.append("\"id\":\"").append(id).append("\"");
        sb.append(",\"timestamp\":").append(timestamp);
        sb.append(",\"type\":\"").append(type.name()).append("\"");
        sb.append(",\"level\":\"").append(level.name()).append("\"");
        
        if (tenantId != null) sb.append(",\"tenantId\":\"").append(tenantId).append("\"");
        if (userId != null) sb.append(",\"userId\":\"").append(userId).append("\"");
        if (objectId != null) sb.append(",\"objectId\":\"").append(objectId).append("\"");
        if (description != null) {
            sb.append(",\"description\":\"")
              .append(description.replace("\"", "\\\""))
              .append("\"");
        }
        
        sb.append(",\"success\":").append(success);
        if (errorMessage != null) {
            sb.append(",\"errorMessage\":\"")
              .append(errorMessage.replace("\"", "\\\""))
              .append("\"");
        }
        sb.append(",\"durationMs\":").append(durationMs);
        
        sb.append("}");
        return sb.toString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AuditLogEntry that = (AuditLogEntry) o;
        return Objects.equals(id, that.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }

    @Override
    public String toString() {
        return "AuditLogEntry{" +
                "id='" + id + '\'' +
                ", type=" + type +
                ", level=" + level +
                ", tenantId='" + tenantId + '\'' +
                ", userId='" + userId + '\'' +
                ", success=" + success +
                ", description='" + description + '\'' +
                '}';
    }
}
