package com.scheduler.audit;

/**
 * 审计日志级别
 * 
 * <p>定义审计日志的严重程度，用于过滤和告警：</p>
 * <ul>
 *   <li>DEBUG：调试信息，详细的操作记录</li>
 *   <li>INFO：普通信息，正常操作记录</li>
 *   <li>WARN：警告信息，需要关注的操作</li>
 *   <li>ERROR：错误信息，操作失败</li>
 *   <li>CRITICAL：严重警告，安全相关事件</li>
 * </ul>
 */
public enum AuditLogLevel {

    /**
     * 调试级别
     * 
     * <p>用于详细的操作记录，如：</p>
     * <ul>
     *   <li>任务执行的详细步骤</li>
     *   <li>系统内部状态变更</li>
     *   <li>配置读取详情</li>
     * </ul>
     */
    DEBUG(100, "DEBUG"),

    /**
     * 信息级别
     * 
     * <p>用于正常的操作记录，如：</p>
     * <ul>
     *   <li>任务提交、启动、完成</li>
     *   <li>用户登录、登出</li>
     *   <li>普通配置变更</li>
     * </ul>
     */
    INFO(200, "INFO"),

    /**
     * 警告级别
     * 
     * <p>用于需要关注的操作，如：</p>
     * <ul>
     *   <li>任务重试</li>
     *   <li>资源使用接近配额</li>
     *   <li>非关键配置错误</li>
     * </ul>
     */
    WARN(300, "WARN"),

    /**
     * 错误级别
     * 
     * <p>用于操作失败的记录，如：</p>
     * <ul>
     *   <li>任务执行失败</li>
     *   <li>认证失败</li>
     *   <li>系统错误</li>
     * </ul>
     */
    ERROR(400, "ERROR"),

    /**
     * 严重警告级别
     * 
     * <p>用于安全相关的严重事件，如：</p>
     * <ul>
     *   <li>异常访问尝试</li>
     *   <li>权限提升尝试</li>
     *   <li>数据泄露风险</li>
     *   <li>系统入侵检测</li>
     * </ul>
     */
    CRITICAL(500, "CRITICAL");

    /** 级别值 */
    private final int value;
    
    /** 级别名称 */
    private final String name;

    AuditLogLevel(int value, String name) {
        this.value = value;
        this.name = name;
    }

    public int getValue() { return value; }
    public String getName() { return name; }

    /**
     * 检查当前级别是否包含指定级别
     *
     * @param level 要检查的级别
     * @return true 表示当前级别 >= 指定级别
     */
    public boolean includes(AuditLogLevel level) {
        return this.value <= level.value;
    }

    /**
     * 检查是否是严重级别（>= WARN）
     */
    public boolean isSevere() {
        return this.value >= WARN.value;
    }

    /**
     * 检查是否是安全级别（CRITICAL）
     */
    public boolean isSecurity() {
        return this == CRITICAL;
    }

    /**
     * 从值获取级别
     */
    public static AuditLogLevel fromValue(int value) {
        for (AuditLogLevel level : values()) {
            if (level.value == value) {
                return level;
            }
        }
        return INFO;
    }

    /**
     * 从名称获取级别
     */
    public static AuditLogLevel fromName(String name) {
        if (name == null) {
            return INFO;
        }
        for (AuditLogLevel level : values()) {
            if (level.name.equalsIgnoreCase(name)) {
                return level;
            }
        }
        return INFO;
    }

    /**
     * 比较两个级别
     *
     * @return 负数表示当前级别更低，正数表示更高
     */
    public int compareTo(AuditLogLevel other) {
        return Integer.compare(this.value, other.value);
    }

    /**
     * 获取最低级别
     */
    public static AuditLogLevel min() {
        return DEBUG;
    }

    /**
     * 获取最高级别
     */
    public static AuditLogLevel max() {
        return CRITICAL;
    }
}
