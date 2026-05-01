package com.scheduler.tenant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 租户管理器
 * 
 * <p>负责管理所有租户，提供：</p>
 * <ul>
 *   <li>租户注册、激活、暂停、删除</li>
 *   <li>租户查询（按ID、按状态、按类型）</li>
 *   <li>资源配额检查和管理</li>
 *   <li>租户上下文传递</li>
 * </ul>
 */
public class TenantManager {
    private static final Logger logger = LoggerFactory.getLogger(TenantManager.class);

    /** 全局实例 */
    private static volatile TenantManager INSTANCE;

    /** 所有租户 */
    private final ConcurrentHashMap<String, Tenant> tenants = new ConcurrentHashMap<>();

    /** 按类型分组的租户 */
    private final ConcurrentHashMap<Tenant.TenantType, Set<String>> tenantsByType = new ConcurrentHashMap<>();

    /** 按状态分组的租户 */
    private final ConcurrentHashMap<Tenant.TenantStatus, Set<String>> tenantsByStatus = new ConcurrentHashMap<>();

    /** 读写锁 */
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    /** 是否已初始化 */
    private final AtomicBoolean initialized = new AtomicBoolean(false);

    /** 系统租户ID */
    public static final String SYSTEM_TENANT_ID = "system";

    /** 默认租户ID */
    public static final String DEFAULT_TENANT_ID = "default";

    /**
     * 获取全局实例
     */
    public static TenantManager getInstance() {
        if (INSTANCE == null) {
            synchronized (TenantManager.class) {
                if (INSTANCE == null) {
                    INSTANCE = new TenantManager();
                }
            }
        }
        return INSTANCE;
    }

    /**
     * 构造函数
     */
    public TenantManager() {
        // 初始化分组映射
        for (Tenant.TenantType type : Tenant.TenantType.values()) {
            tenantsByType.put(type, ConcurrentHashMap.newKeySet());
        }
        for (Tenant.TenantStatus status : Tenant.TenantStatus.values()) {
            tenantsByStatus.put(status, ConcurrentHashMap.newKeySet());
        }
    }

    /**
     * 初始化
     */
    public void initialize() {
        if (initialized.compareAndSet(false, true)) {
            // 创建系统租户
            Tenant systemTenant = Tenant.builder(SYSTEM_TENANT_ID)
                    .name("System")
                    .type(Tenant.TenantType.INTERNAL)
                    .resourceQuota(ResourceQuota.unlimited())
                    .build();
            systemTenant.activate();
            registerTenant(systemTenant);

            // 创建默认租户
            Tenant defaultTenant = Tenant.builder(DEFAULT_TENANT_ID)
                    .name("Default")
                    .type(Tenant.TenantType.TRIAL)
                    .resourceQuota(ResourceQuota.defaultQuota())
                    .build();
            defaultTenant.activate();
            registerTenant(defaultTenant);

            logger.info("TenantManager initialized with system and default tenants");
        }
    }

    // ==================== 租户注册/注销 ====================

    /**
     * 注册租户
     */
    public void registerTenant(Tenant tenant) {
        if (tenant == null) {
            throw new IllegalArgumentException("Tenant cannot be null");
        }

        String tenantId = tenant.getTenantId();
        
        lock.writeLock().lock();
        try {
            Tenant existing = tenants.putIfAbsent(tenantId, tenant);
            if (existing != null) {
                throw new IllegalArgumentException("Tenant already exists: " + tenantId);
            }

            // 更新分组
            tenantsByType.get(tenant.getType()).add(tenantId);
            tenantsByStatus.get(tenant.getStatus()).add(tenantId);

            logger.info("Registered tenant: {} ({})", tenant.getName(), tenantId);

        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 注销租户（软删除）
     */
    public void unregisterTenant(String tenantId) {
        if (tenantId == null || SYSTEM_TENANT_ID.equals(tenantId)) {
            return;
        }

        lock.writeLock().lock();
        try {
            Tenant tenant = tenants.get(tenantId);
            if (tenant != null) {
                // 标记为删除
                tenant.delete();

                // 更新状态分组
                tenantsByStatus.get(Tenant.TenantStatus.DELETED).add(tenantId);
                for (Tenant.TenantStatus status : Tenant.TenantStatus.values()) {
                    if (status != Tenant.TenantStatus.DELETED) {
                        tenantsByStatus.get(status).remove(tenantId);
                    }
                }

                logger.info("Unregistered tenant: {}", tenantId);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 永久删除租户
     */
    public void deleteTenantPermanently(String tenantId) {
        if (tenantId == null || SYSTEM_TENANT_ID.equals(tenantId)) {
            return;
        }

        lock.writeLock().lock();
        try {
            Tenant tenant = tenants.remove(tenantId);
            if (tenant != null) {
                tenantsByType.get(tenant.getType()).remove(tenantId);
                for (Tenant.TenantStatus status : Tenant.TenantStatus.values()) {
                    tenantsByStatus.get(status).remove(tenantId);
                }
                logger.info("Permanently deleted tenant: {}", tenantId);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    // ==================== 租户查询 ====================

    /**
     * 获取租户
     */
    public Tenant getTenant(String tenantId) {
        if (tenantId == null) {
            return getDefaultTenant();
        }
        return tenants.get(tenantId);
    }

    /**
     * 获取租户（如果不存在则创建）
     */
    public Tenant getOrCreateTenant(String tenantId) {
        if (tenantId == null) {
            return getDefaultTenant();
        }
        return tenants.computeIfAbsent(tenantId, id -> {
            Tenant tenant = Tenant.builder(id)
                    .name(id)
                    .type(Tenant.TenantType.TRIAL)
                    .resourceQuota(ResourceQuota.trialQuota())
                    .build();
            tenant.activate();
            registerTenant(tenant);
            return tenant;
        });
    }

    /**
     * 获取系统租户
     */
    public Tenant getSystemTenant() {
        initialize();
        return getTenant(SYSTEM_TENANT_ID);
    }

    /**
     * 获取默认租户
     */
    public Tenant getDefaultTenant() {
        initialize();
        return getTenant(DEFAULT_TENANT_ID);
    }

    /**
     * 检查租户是否存在
     */
    public boolean tenantExists(String tenantId) {
        return tenantId != null && tenants.containsKey(tenantId);
    }

    /**
     * 检查租户是否活跃
     */
    public boolean isTenantActive(String tenantId) {
        Tenant tenant = getTenant(tenantId);
        return tenant != null && tenant.isActive();
    }

    // ==================== 租户状态管理 ====================

    /**
     * 激活租户
     */
    public void activateTenant(String tenantId) {
        Tenant tenant = getTenant(tenantId);
        if (tenant != null) {
            Tenant.TenantStatus oldStatus = tenant.getStatus();
            tenant.activate();
            
            // 更新状态分组
            if (oldStatus != tenant.getStatus()) {
                lock.writeLock().lock();
                try {
                    tenantsByStatus.get(oldStatus).remove(tenantId);
                    tenantsByStatus.get(tenant.getStatus()).add(tenantId);
                } finally {
                    lock.writeLock().unlock();
                }
            }
            
            logger.info("Activated tenant: {}", tenantId);
        }
    }

    /**
     * 暂停租户
     */
    public void suspendTenant(String tenantId) {
        if (SYSTEM_TENANT_ID.equals(tenantId)) {
            logger.warn("Cannot suspend system tenant");
            return;
        }

        Tenant tenant = getTenant(tenantId);
        if (tenant != null) {
            Tenant.TenantStatus oldStatus = tenant.getStatus();
            tenant.suspend();
            
            if (oldStatus != tenant.getStatus()) {
                lock.writeLock().lock();
                try {
                    tenantsByStatus.get(oldStatus).remove(tenantId);
                    tenantsByStatus.get(tenant.getStatus()).add(tenantId);
                } finally {
                    lock.writeLock().unlock();
                }
            }
            
            logger.info("Suspended tenant: {}", tenantId);
        }
    }

    /**
     * 恢复租户
     */
    public void resumeTenant(String tenantId) {
        Tenant tenant = getTenant(tenantId);
        if (tenant != null) {
            Tenant.TenantStatus oldStatus = tenant.getStatus();
            tenant.resume();
            
            if (oldStatus != tenant.getStatus()) {
                lock.writeLock().lock();
                try {
                    tenantsByStatus.get(oldStatus).remove(tenantId);
                    tenantsByStatus.get(tenant.getStatus()).add(tenantId);
                } finally {
                    lock.writeLock().unlock();
                }
            }
            
            logger.info("Resumed tenant: {}", tenantId);
        }
    }

    // ==================== 租户列表查询 ====================

    /**
     * 获取所有租户ID
     */
    public Set<String> getAllTenantIds() {
        return new LinkedHashSet<>(tenants.keySet());
    }

    /**
     * 获取所有活跃租户
     */
    public Set<String> getActiveTenantIds() {
        return new LinkedHashSet<>(tenantsByStatus.get(Tenant.TenantStatus.ACTIVE));
    }

    /**
     * 按类型获取租户
     */
    public Set<String> getTenantIdsByType(Tenant.TenantType type) {
        Set<String> ids = tenantsByType.get(type);
        return ids != null ? new LinkedHashSet<>(ids) : Collections.emptySet();
    }

    /**
     * 按状态获取租户
     */
    public Set<String> getTenantIdsByStatus(Tenant.TenantStatus status) {
        Set<String> ids = tenantsByStatus.get(status);
        return ids != null ? new LinkedHashSet<>(ids) : Collections.emptySet();
    }

    /**
     * 获取租户数量
     */
    public int getTenantCount() {
        return tenants.size();
    }

    /**
     * 获取活跃租户数量
     */
    public int getActiveTenantCount() {
        return tenantsByStatus.get(Tenant.TenantStatus.ACTIVE).size();
    }

    // ==================== 资源配额管理 ====================

    /**
     * 检查租户是否有足够的资源
     */
    public boolean hasEnoughResources(String tenantId, ResourceUsage requested) {
        Tenant tenant = getTenant(tenantId);
        return tenant != null && tenant.hasEnoughResources(requested);
    }

    /**
     * 尝试申请资源
     */
    public boolean tryAcquireResources(String tenantId, ResourceUsage requested) {
        Tenant tenant = getTenant(tenantId);
        return tenant != null && tenant.tryAcquireResources(requested);
    }

    /**
     * 释放资源
     */
    public void releaseResources(String tenantId, ResourceUsage requested) {
        Tenant tenant = getTenant(tenantId);
        if (tenant != null) {
            tenant.releaseResources(requested);
        }
    }

    // ==================== 统计信息 ====================

    /**
     * 获取管理器统计
     */
    public ManagerStats getStats() {
        Map<Tenant.TenantType, Integer> typeCounts = new LinkedHashMap<>();
        Map<Tenant.TenantStatus, Integer> statusCounts = new LinkedHashMap<>();

        for (Tenant.TenantType type : Tenant.TenantType.values()) {
            typeCounts.put(type, tenantsByType.get(type).size());
        }
        for (Tenant.TenantStatus status : Tenant.TenantStatus.values()) {
            statusCounts.put(status, tenantsByStatus.get(status).size());
        }

        return new ManagerStats(
            tenants.size(),
            getActiveTenantCount(),
            typeCounts,
            statusCounts
        );
    }

    /**
     * 管理器统计
     */
    public static class ManagerStats {
        private final int totalTenants;
        private final int activeTenants;
        private final Map<Tenant.TenantType, Integer> typeCounts;
        private final Map<Tenant.TenantStatus, Integer> statusCounts;

        public ManagerStats(int totalTenants, int activeTenants,
                            Map<Tenant.TenantType, Integer> typeCounts,
                            Map<Tenant.TenantStatus, Integer> statusCounts) {
            this.totalTenants = totalTenants;
            this.activeTenants = activeTenants;
            this.typeCounts = typeCounts;
            this.statusCounts = statusCounts;
        }

        public int getTotalTenants() { return totalTenants; }
        public int getActiveTenants() { return activeTenants; }
        public Map<Tenant.TenantType, Integer> getTypeCounts() { return typeCounts; }
        public Map<Tenant.TenantStatus, Integer> getStatusCounts() { return statusCounts; }

        @Override
        public String toString() {
            return "ManagerStats{" +
                    "total=" + totalTenants +
                    ", active=" + activeTenants +
                    ", typeCounts=" + typeCounts +
                    ", statusCounts=" + statusCounts +
                    '}';
        }
    }
}
