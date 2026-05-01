package com.scheduler.tenant;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 租户上下文
 * 
 * <p>在线程本地存储中维护当前执行的租户信息，包括：</p>
 * <ul>
 *   <li>租户ID</li>
 *   <li>用户ID</li>
 *   <li>请求ID</li>
 *   <li>自定义属性</li>
 * </ul>
 * 
 * <p>使用示例：</p>
 * <pre>
 * // 设置租户上下文
 * try (TenantContext ctx = TenantContext.setCurrent("tenant-123", "user-456")) {
 *     // 执行代码
 *     String tenantId = TenantContext.getCurrentTenantId();
 * }
 * // 自动清除上下文
 * </pre>
 */
public class TenantContext implements AutoCloseable {

    /** 线程本地存储 */
    private static final ThreadLocal<TenantContext> CURRENT = new ThreadLocal<>();

    /** 租户ID */
    private final String tenantId;

    /** 用户ID */
    private final String userId;

    /** 请求ID */
    private final String requestId;

    /** 自定义属性 */
    private final Map<String, Object> attributes = new ConcurrentHashMap<>();

    /** 之前的上下文（用于嵌套调用） */
    private final TenantContext previous;

    /**
     * 构造函数
     */
    private TenantContext(String tenantId, String userId, String requestId) {
        this.tenantId = tenantId;
        this.userId = userId;
        this.requestId = requestId;
        this.previous = CURRENT.get();
    }

    // ==================== 静态方法 ====================

    /**
     * 获取当前租户ID
     */
    public static String getCurrentTenantId() {
        TenantContext ctx = CURRENT.get();
        if (ctx != null) {
            return ctx.getTenantId();
        }
        return TenantManager.DEFAULT_TENANT_ID;
    }

    /**
     * 获取当前用户ID
     */
    public static String getCurrentUserId() {
        TenantContext ctx = CURRENT.get();
        if (ctx != null) {
            return ctx.getUserId();
        }
        return null;
    }

    /**
     * 获取当前请求ID
     */
    public static String getCurrentRequestId() {
        TenantContext ctx = CURRENT.get();
        if (ctx != null) {
            return ctx.getRequestId();
        }
        return null;
    }

    /**
     * 获取当前租户
     */
    public static Tenant getCurrentTenant() {
        return TenantManager.getInstance().getTenant(getCurrentTenantId());
    }

    /**
     * 获取当前上下文
     */
    public static TenantContext getCurrent() {
        return CURRENT.get();
    }

    /**
     * 检查是否有当前上下文
     */
    public static boolean hasCurrent() {
        return CURRENT.get() != null;
    }

    /**
     * 设置当前上下文（返回AutoCloseable，用于try-with-resources）
     */
    public static TenantContext setCurrent(String tenantId) {
        return setCurrent(tenantId, null, null);
    }

    /**
     * 设置当前上下文
     */
    public static TenantContext setCurrent(String tenantId, String userId) {
        return setCurrent(tenantId, userId, null);
    }

    /**
     * 设置当前上下文
     */
    public static TenantContext setCurrent(String tenantId, String userId, String requestId) {
        TenantContext ctx = new TenantContext(tenantId, userId, requestId);
        CURRENT.set(ctx);
        return ctx;
    }

    /**
     * 设置当前上下文（从租户对象）
     */
    public static TenantContext setCurrent(Tenant tenant) {
        if (tenant == null) {
            return setCurrent(TenantManager.DEFAULT_TENANT_ID);
        }
        return setCurrent(tenant.getTenantId());
    }

    /**
     * 清除当前上下文
     */
    public static void clear() {
        CURRENT.remove();
    }

    /**
     * 运行任务（带租户上下文）
     */
    public static <T> T runWithTenant(String tenantId, java.util.function.Supplier<T> task) {
        try (TenantContext ignored = setCurrent(tenantId)) {
            return task.get();
        }
    }

    /**
     * 运行任务（带租户上下文）
     */
    public static void runWithTenant(String tenantId, Runnable task) {
        try (TenantContext ignored = setCurrent(tenantId)) {
            task.run();
        }
    }

    // ==================== 实例方法 ====================

    public String getTenantId() { return tenantId; }
    public String getUserId() { return userId; }
    public String getRequestId() { return requestId; }

    /**
     * 设置属性
     */
    public void setAttribute(String key, Object value) {
        if (key != null) {
            if (value != null) {
                attributes.put(key, value);
            } else {
                attributes.remove(key);
            }
        }
    }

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
     * 获取所有属性
     */
    public Map<String, Object> getAttributes() {
        return new ConcurrentHashMap<>(attributes);
    }

    /**
     * AutoCloseable接口实现
     * 恢复之前的上下文
     */
    @Override
    public void close() {
        if (previous != null) {
            CURRENT.set(previous);
        } else {
            CURRENT.remove();
        }
    }

    @Override
    public String toString() {
        return "TenantContext{" +
                "tenantId='" + tenantId + '\'' +
                ", userId='" + userId + '\'' +
                ", requestId='" + requestId + '\'' +
                ", attributes=" + attributes +
                '}';
    }
}
