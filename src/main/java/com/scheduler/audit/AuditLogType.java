package com.scheduler.audit;

/**
 * 审计日志类型
 * 
 * <p>定义审计日志的操作类型，用于分类和查询：</p>
 * <ul>
 *   <li>租户管理：租户的创建、激活、暂停、删除</li>
 *   <li>用户管理：用户的创建、修改、删除、登录</li>
 *   <li>任务管理：任务的提交、启动、暂停、取消、删除</li>
 *   <li>调度管理：调度器的启动、停止、配置变更</li>
 *   <li>系统管理：系统级别的操作</li>
 *   <li>安全事件：认证、授权、异常访问</li>
 * </ul>
 */
public enum AuditLogType {

    // ==================== 租户管理 ====================
    
    /** 租户创建 */
    TENANT_CREATE("TENANT", "CREATE", "创建租户"),
    
    /** 租户更新 */
    TENANT_UPDATE("TENANT", "UPDATE", "更新租户"),
    
    /** 租户激活 */
    TENANT_ACTIVATE("TENANT", "ACTIVATE", "激活租户"),
    
    /** 租户暂停 */
    TENANT_SUSPEND("TENANT", "SUSPEND", "暂停租户"),
    
    /** 租户删除 */
    TENANT_DELETE("TENANT", "DELETE", "删除租户"),
    
    /** 租户配额修改 */
    TENANT_QUOTA_CHANGE("TENANT", "QUOTA_CHANGE", "修改租户配额"),

    // ==================== 用户管理 ====================
    
    /** 用户创建 */
    USER_CREATE("USER", "CREATE", "创建用户"),
    
    /** 用户更新 */
    USER_UPDATE("USER", "UPDATE", "更新用户"),
    
    /** 用户删除 */
    USER_DELETE("USER", "DELETE", "删除用户"),
    
    /** 用户登录 */
    USER_LOGIN("USER", "LOGIN", "用户登录"),
    
    /** 用户登出 */
    USER_LOGOUT("USER", "LOGOUT", "用户登出"),
    
    /** 密码修改 */
    USER_PASSWORD_CHANGE("USER", "PASSWORD_CHANGE", "修改密码"),
    
    /** 权限变更 */
    USER_PERMISSION_CHANGE("USER", "PERMISSION_CHANGE", "变更权限"),

    // ==================== 任务管理 ====================
    
    /** 任务提交 */
    TASK_SUBMIT("TASK", "SUBMIT", "提交任务"),
    
    /** 任务启动 */
    TASK_START("TASK", "START", "启动任务"),
    
    /** 任务暂停 */
    TASK_PAUSE("TASK", "PAUSE", "暂停任务"),
    
    /** 任务恢复 */
    TASK_RESUME("TASK", "RESUME", "恢复任务"),
    
    /** 任务取消 */
    TASK_CANCEL("TASK", "CANCEL", "取消任务"),
    
    /** 任务删除 */
    TASK_DELETE("TASK", "DELETE", "删除任务"),
    
    /** 任务重试 */
    TASK_RETRY("TASK", "RETRY", "重试任务"),
    
    /** 任务超时 */
    TASK_TIMEOUT("TASK", "TIMEOUT", "任务超时"),
    
    /** 任务失败 */
    TASK_FAILURE("TASK", "FAILURE", "任务失败"),

    // ==================== DAG管理 ====================
    
    /** DAG创建 */
    DAG_CREATE("DAG", "CREATE", "创建DAG"),
    
    /** DAG更新 */
    DAG_UPDATE("DAG", "UPDATE", "更新DAG"),
    
    /** DAG启动 */
    DAG_START("DAG", "START", "启动DAG"),
    
    /** DAG暂停 */
    DAG_PAUSE("DAG", "PAUSE", "暂停DAG"),
    
    /** DAG取消 */
    DAG_CANCEL("DAG", "CANCEL", "取消DAG"),
    
    /** DAG删除 */
    DAG_DELETE("DAG", "DELETE", "删除DAG"),

    // ==================== 调度管理 ====================
    
    /** 调度器启动 */
    SCHEDULER_START("SCHEDULER", "START", "启动调度器"),
    
    /** 调度器停止 */
    SCHEDULER_STOP("SCHEDULER", "STOP", "停止调度器"),
    
    /** 调度器配置变更 */
    SCHEDULER_CONFIG_CHANGE("SCHEDULER", "CONFIG_CHANGE", "修改调度器配置"),

    // ==================== 安全事件 ====================
    
    /** 认证成功 */
    AUTH_SUCCESS("SECURITY", "AUTH_SUCCESS", "认证成功"),
    
    /** 认证失败 */
    AUTH_FAILURE("SECURITY", "AUTH_FAILURE", "认证失败"),
    
    /** 权限拒绝 */
    PERMISSION_DENIED("SECURITY", "PERMISSION_DENIED", "权限拒绝"),
    
    /** 异常访问 */
    ANOMALY_ACCESS("SECURITY", "ANOMALY_ACCESS", "异常访问"),
    
    /** 会话过期 */
    SESSION_EXPIRED("SECURITY", "SESSION_EXPIRED", "会话过期"),

    // ==================== 系统管理 ====================
    
    /** 系统启动 */
    SYSTEM_START("SYSTEM", "START", "系统启动"),
    
    /** 系统停止 */
    SYSTEM_STOP("SYSTEM", "STOP", "系统停止"),
    
    /** 配置变更 */
    SYSTEM_CONFIG_CHANGE("SYSTEM", "CONFIG_CHANGE", "系统配置变更"),
    
    /** 数据备份 */
    SYSTEM_BACKUP("SYSTEM", "BACKUP", "数据备份"),
    
    /** 数据恢复 */
    SYSTEM_RESTORE("SYSTEM", "RESTORE", "数据恢复"),

    // ==================== 其他 ====================
    
    /** 未知操作 */
    UNKNOWN("OTHER", "UNKNOWN", "未知操作");

    /** 分类 */
    private final String category;
    
    /** 操作 */
    private final String action;
    
    /** 描述 */
    private final String description;

    AuditLogType(String category, String action, String description) {
        this.category = category;
        this.action = action;
        this.description = description;
    }

    public String getCategory() { return category; }
    public String getAction() { return action; }
    public String getDescription() { return description; }

    /**
     * 检查是否是安全事件
     */
    public boolean isSecurityEvent() {
        return "SECURITY".equals(category);
    }

    /**
     * 检查是否是任务相关
     */
    public boolean isTaskRelated() {
        return "TASK".equals(category) || "DAG".equals(category);
    }

    /**
     * 检查是否是用户相关
     */
    public boolean isUserRelated() {
        return "USER".equals(category);
    }

    /**
     * 检查是否是租户相关
     */
    public boolean isTenantRelated() {
        return "TENANT".equals(category);
    }

    /**
     * 获取分类列表
     */
    public static java.util.List<String> getCategories() {
        java.util.Set<String> categories = new java.util.LinkedHashSet<>();
        for (AuditLogType type : values()) {
            categories.add(type.category);
        }
        return new java.util.ArrayList<>(categories);
    }

    /**
     * 按分类获取类型
     */
    public static java.util.List<AuditLogType> getByCategory(String category) {
        java.util.List<AuditLogType> result = new java.util.ArrayList<>();
        for (AuditLogType type : values()) {
            if (type.category.equals(category)) {
                result.add(type);
            }
        }
        return result;
    }
}
