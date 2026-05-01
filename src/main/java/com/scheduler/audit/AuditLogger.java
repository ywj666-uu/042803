package com.scheduler.audit;

import com.scheduler.tenant.TenantContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 审计日志管理器
 * 
 * <p>提供审计日志的记录、查询、管理功能，特性：</p>
 * <ul>
 *   <li>支持同步/异步记录</li>
 *   <li>自动收集租户和用户上下文</li>
 *   <li>支持SPI扩展存储</li>
 *   <li>支持日志级别过滤</li>
 * </ul>
 */
public class AuditLogger {
    private static final Logger logger = LoggerFactory.getLogger(AuditLogger.class);

    /** 全局实例 */
    private static volatile AuditLogger INSTANCE;

    /** 存储 */
    private final AuditLogStore store;

    /** 最低记录级别 */
    private final AuditLogLevel minLevel;

    /** 是否启用 */
    private final AtomicBoolean enabled = new AtomicBoolean(true);

    /** 是否异步记录 */
    private final boolean async;

    /** 异步执行器 */
    private final ExecutorService executor;

    /** 异步队列 */
    private final ConcurrentLinkedQueue<AuditLogEntry> asyncQueue;

    /** 队列最大容量 */
    private final int maxQueueSize;

    /**
     * 获取全局实例
     */
    public static AuditLogger getInstance() {
        if (INSTANCE == null) {
            synchronized (AuditLogger.class) {
                if (INSTANCE == null) {
                    INSTANCE = new AuditLogger();
                }
            }
        }
        return INSTANCE;
    }

    /**
     * 默认构造函数
     */
    public AuditLogger() {
        this(new MemoryAuditLogStore(), AuditLogLevel.INFO, true, 10000);
    }

    /**
     * 构造函数
     *
     * @param store        存储实现
     * @param minLevel     最低记录级别
     * @param async        是否异步
     * @param maxQueueSize 最大队列大小
     */
    public AuditLogger(AuditLogStore store, AuditLogLevel minLevel, boolean async, int maxQueueSize) {
        this.store = store != null ? store : new MemoryAuditLogStore();
        this.minLevel = minLevel != null ? minLevel : AuditLogLevel.INFO;
        this.async = async;
        this.maxQueueSize = maxQueueSize;
        this.asyncQueue = async ? new ConcurrentLinkedQueue<>() : null;

        if (async) {
            this.executor = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "audit-logger");
                t.setDaemon(true);
                return t;
            });
            // 启动异步处理线程
            startAsyncProcessor();
        } else {
            this.executor = null;
        }

        logger.info("AuditLogger initialized: async={}, minLevel={}", async, minLevel);
    }

    /**
     * 启动异步处理器
     */
    private void startAsyncProcessor() {
        executor.submit(() -> {
            while (!Thread.currentThread().isInterrupted() && enabled.get()) {
                try {
                    AuditLogEntry entry = asyncQueue.poll();
                    if (entry != null) {
                        store.store(entry);
                    } else {
                        Thread.sleep(100);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    logger.error("Error processing async audit log", e);
                }
            }
            
            // 清理剩余日志
            AuditLogEntry entry;
            while ((entry = asyncQueue.poll()) != null) {
                try {
                    store.store(entry);
                } catch (Exception e) {
                    logger.error("Error processing remaining audit log", e);
                }
            }
        });
    }

    // ==================== 记录日志 ====================

    /**
     * 记录审计日志
     */
    public void log(AuditLogEntry entry) {
        if (!enabled.get()) {
            return;
        }
        if (entry == null) {
            return;
        }
        if (entry.getLevel().getValue() < minLevel.getValue()) {
            return;
        }

        if (async) {
            if (asyncQueue.size() >= maxQueueSize) {
                logger.warn("Audit log queue is full ({}), dropping entry", maxQueueSize);
                return;
            }
            asyncQueue.offer(entry);
        } else {
            store.store(entry);
        }
    }

    /**
     * 记录审计日志（便捷方法）
     */
    public void log(AuditLogType type, String description) {
        log(type, AuditLogLevel.INFO, description, true, null, null);
    }

    /**
     * 记录审计日志（带级别）
     */
    public void log(AuditLogType type, AuditLogLevel level, String description) {
        log(type, level, description, true, null, null);
    }

    /**
     * 记录审计日志（完整参数）
     */
    public void log(AuditLogType type, AuditLogLevel level, String description,
                    boolean success, String errorMessage, Map<String, Object> attributes) {
        if (!enabled.get()) {
            return;
        }
        if (level.getValue() < minLevel.getValue()) {
            return;
        }

        AuditLogEntry.Builder builder = AuditLogEntry.builder()
                .type(type)
                .level(level)
                .description(description)
                .success(success)
                .errorMessage(errorMessage);

        // 自动获取租户上下文
        if (TenantContext.hasCurrent()) {
            builder.tenantId(TenantContext.getCurrentTenantId())
                   .userId(TenantContext.getCurrentUserId())
                   .requestId(TenantContext.getCurrentRequestId());
        }

        // 添加属性
        if (attributes != null) {
            builder.attributes(attributes);
        }

        log(builder.build());
    }

    // ==================== 便捷方法 ====================

    /**
     * 记录任务提交
     */
    public void logTaskSubmit(String taskId, String taskName) {
        log(AuditLogEntry.builder()
                .type(AuditLogType.TASK_SUBMIT)
                .level(AuditLogLevel.INFO)
                .objectId(taskId)
                .objectType("TASK")
                .description("Submit task: " + taskName)
                .success(true)
                .build());
    }

    /**
     * 记录任务启动
     */
    public void logTaskStart(String taskId, String taskName) {
        log(AuditLogEntry.builder()
                .type(AuditLogType.TASK_START)
                .level(AuditLogLevel.INFO)
                .objectId(taskId)
                .objectType("TASK")
                .description("Start task: " + taskName)
                .success(true)
                .build());
    }

    /**
     * 记录任务成功
     */
    public void logTaskSuccess(String taskId, String taskName, long durationMs) {
        log(AuditLogEntry.builder()
                .type(AuditLogType.TASK_SUCCESS)
                .level(AuditLogLevel.INFO)
                .objectId(taskId)
                .objectType("TASK")
                .description("Task succeeded: " + taskName)
                .success(true)
                .durationMs(durationMs)
                .build());
    }

    /**
     * 记录任务失败
     */
    public void logTaskFailure(String taskId, String taskName, String errorMessage, long durationMs) {
        log(AuditLogEntry.builder()
                .type(AuditLogType.TASK_FAILURE)
                .level(AuditLogLevel.ERROR)
                .objectId(taskId)
                .objectType("TASK")
                .description("Task failed: " + taskName)
                .success(false)
                .errorMessage(errorMessage)
                .durationMs(durationMs)
                .build());
    }

    /**
     * 记录任务取消
     */
    public void logTaskCancel(String taskId, String taskName) {
        log(AuditLogEntry.builder()
                .type(AuditLogType.TASK_CANCEL)
                .level(AuditLogLevel.WARN)
                .objectId(taskId)
                .objectType("TASK")
                .description("Task cancelled: " + taskName)
                .success(true)
                .build());
    }

    /**
     * 记录用户登录
     */
    public void logUserLogin(String userId, boolean success, String ip) {
        AuditLogType type = success ? AuditLogType.USER_LOGIN : AuditLogType.AUTH_FAILURE;
        AuditLogLevel level = success ? AuditLogLevel.INFO : AuditLogLevel.WARN;
        String desc = success ? "User login: " + userId : "Login failed: " + userId;

        log(AuditLogEntry.builder()
                .type(type)
                .level(level)
                .userId(userId)
                .clientIp(ip)
                .description(desc)
                .success(success)
                .build());
    }

    /**
     * 记录权限拒绝
     */
    public void logPermissionDenied(String userId, String action, String resource) {
        log(AuditLogEntry.builder()
                .type(AuditLogType.PERMISSION_DENIED)
                .level(AuditLogLevel.CRITICAL)
                .userId(userId)
                .description("Permission denied: " + action + " on " + resource)
                .success(false)
                .attribute("action", action)
                .attribute("resource", resource)
                .build());
    }

    /**
     * 记录租户创建
     */
    public void logTenantCreate(String tenantId, String tenantName) {
        log(AuditLogEntry.builder()
                .type(AuditLogType.TENANT_CREATE)
                .level(AuditLogLevel.INFO)
                .tenantId(tenantId)
                .objectId(tenantId)
                .objectType("TENANT")
                .description("Create tenant: " + tenantName)
                .success(true)
                .build());
    }

    /**
     * 记录DAG启动
     */
    public void logDAGStart(String dagId, String dagName, int nodeCount) {
        log(AuditLogEntry.builder()
                .type(AuditLogType.DAG_START)
                .level(AuditLogLevel.INFO)
                .objectId(dagId)
                .objectType("DAG")
                .description("Start DAG: " + dagName + " (nodes: " + nodeCount + ")")
                .success(true)
                .attribute("nodeCount", nodeCount)
                .build());
    }

    // ==================== 查询 ====================

    /**
     * 按ID获取
     */
    public AuditLogEntry getById(String id) {
        return store.getById(id);
    }

    /**
     * 按租户查询
     */
    public List<AuditLogEntry> getByTenant(String tenantId, int limit) {
        return store.getByTenant(tenantId, limit);
    }

    /**
     * 按类型查询
     */
    public List<AuditLogEntry> getByType(AuditLogType type, int limit) {
        return store.getByType(type, limit);
    }

    /**
     * 按级别查询
     */
    public List<AuditLogEntry> getByLevel(AuditLogLevel minLevel, int limit) {
        return store.getByLevel(minLevel, limit);
    }

    /**
     * 按用户查询
     */
    public List<AuditLogEntry> getByUser(String userId, int limit) {
        return store.getByUser(userId, limit);
    }

    /**
     * 综合查询
     */
    public List<AuditLogEntry> query(AuditLogStore.Query query) {
        return store.query(query);
    }

    /**
     * 统计
     */
    public long count(AuditLogStore.Query query) {
        return store.count(query);
    }

    // ==================== 管理方法 ====================

    /**
     * 启用/禁用
     */
    public void setEnabled(boolean enabled) {
        this.enabled.set(enabled);
        logger.info("AuditLogger {}", enabled ? "enabled" : "disabled");
    }

    public boolean isEnabled() {
        return enabled.get();
    }

    /**
     * 获取最低级别
     */
    public AuditLogLevel getMinLevel() {
        return minLevel;
    }

    /**
     * 获取存储
     */
    public AuditLogStore getStore() {
        return store;
    }

    /**
     * 清理旧日志
     */
    public long purge(long beforeTime) {
        return store.purge(beforeTime);
    }

    /**
     * 关闭
     */
    public void close() {
        enabled.set(false);
        if (executor != null && !executor.isShutdown()) {
            executor.shutdown();
        }
        if (store != null) {
            store.close();
        }
        logger.info("AuditLogger closed");
    }
}
