package com.scheduler.tenant;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 租户模型
 * 
 * <p>租户是多租户系统中的基本隔离单元，每个租户拥有：</p>
 * <ul>
 *   <li>独立的资源配额（CPU、内存、并发数等）</li>
 *   <li>独立的用户和权限管理</li>
 *   <li>独立的任务数据和执行环境</li>
 *   <li>独立的监控和审计日志</li>
 * </ul>
 * 
 * <p>租户生命周期：</p>
 * <pre>
 * CREATED → ACTIVE → SUSPENDED → DELETED
 *              ↑         ↓
 *              └─────────┘
 * </pre>
 */
public class Tenant {

    /** 租户状态 */
    public enum TenantStatus {
        /** 已创建（未激活） */
        CREATED,
        /** 活跃（正常使用） */
        ACTIVE,
        /** 已暂停（不可使用） */
        SUSPENDED,
        /** 已删除（软删除） */
        DELETED
    }

    /** 租户类型 */
    public enum TenantType {
        /** 内部租户（平台自身使用） */
        INTERNAL,
        /** 付费租户（正式客户） */
        PAID,
        /** 试用租户（免费试用） */
        TRIAL,
        /** 社区租户（开源/社区版） */
        COMMUNITY
    }

    // ==================== 核心字段 ====================

    /** 租户ID（唯一标识） */
    private final String tenantId;

    /** 租户名称 */
    private final String name;

    /** 租户代码（用于API路径等） */
    private final String code;

    /** 租户描述 */
    private final String description;

    /** 租户类型 */
    private final TenantType type;

    /** 租户状态 */
    private final AtomicReference<TenantStatus> status = new AtomicReference<>(TenantStatus.CREATED);

    /** 资源配额 */
    private final ResourceQuota resourceQuota;

    /** 已使用资源 */
    private final ResourceUsage resourceUsage;

    /** 租户属性 */
    private final Map<String, Object> attributes = new ConcurrentHashMap<>();

    /** 标签 */
    private final Set<String> tags = ConcurrentHashMap.newKeySet();

    /** 创建时间 */
    private final long createdAt;

    /** 更新时间 */
    private volatile long updatedAt;

    /** 激活时间 */
    private volatile long activatedAt;

    /** 过期时间（null表示永不过期） */
    private volatile Long expiresAt;

    /** 联系人信息 */
    private final ContactInfo contactInfo;

    /** 是否启用 */
    private final AtomicBoolean enabled = new AtomicBoolean(true);

    // ==================== 构造函数 ====================

    /**
     * 构造函数
     *
     * @param tenantId 租户ID
     * @param name     租户名称
     * @param type     租户类型
     */
    public Tenant(String tenantId, String name, TenantType type) {
        this(tenantId, name, tenantId.toLowerCase(), null, type, null, null);
    }

    /**
     * 构造函数
     *
     * @param tenantId      租户ID
     * @param name          租户名称
     * @param code          租户代码
     * @param description   租户描述
     * @param type          租户类型
     * @param resourceQuota 资源配额
     * @param contactInfo   联系人信息
     */
    public Tenant(String tenantId, String name, String code, String description,
                  TenantType type, ResourceQuota resourceQuota, ContactInfo contactInfo) {
        this.tenantId = Objects.requireNonNull(tenantId, "Tenant ID cannot be null");
        this.name = Objects.requireNonNull(name, "Tenant name cannot be null");
        this.code = code != null ? code : tenantId.toLowerCase();
        this.description = description;
        this.type = type != null ? type : TenantType.TRIAL;
        this.resourceQuota = resourceQuota != null ? resourceQuota : ResourceQuota.defaultQuota();
        this.resourceUsage = new ResourceUsage();
        this.contactInfo = contactInfo != null ? contactInfo : new ContactInfo();
        this.createdAt = System.currentTimeMillis();
        this.updatedAt = this.createdAt;
    }

    // ==================== 获取器 ====================

    public String getTenantId() { return tenantId; }
    public String getName() { return name; }
    public String getCode() { return code; }
    public String getDescription() { return description; }
    public TenantType getType() { return type; }
    public TenantStatus getStatus() { return status.get(); }
    public ResourceQuota getResourceQuota() { return resourceQuota; }
    public ResourceUsage getResourceUsage() { return resourceUsage; }
    public long getCreatedAt() { return createdAt; }
    public long getUpdatedAt() { return updatedAt; }
    public long getActivatedAt() { return activatedAt; }
    public Long getExpiresAt() { return expiresAt; }
    public ContactInfo getContactInfo() { return contactInfo; }

    /**
     * 检查是否活跃
     */
    public boolean isActive() {
        return status.get() == TenantStatus.ACTIVE && enabled.get();
    }

    /**
     * 检查是否已过期
     */
    public boolean isExpired() {
        return expiresAt != null && System.currentTimeMillis() > expiresAt;
    }

    /**
     * 检查是否可以使用
     */
    public boolean canUse() {
        return isActive() && !isExpired();
    }

    // ==================== 状态管理 ====================

    /**
     * 激活租户
     */
    public void activate() {
        if (status.compareAndSet(TenantStatus.CREATED, TenantStatus.ACTIVE) ||
            status.compareAndSet(TenantStatus.SUSPENDED, TenantStatus.ACTIVE)) {
            this.activatedAt = System.currentTimeMillis();
            this.updatedAt = System.currentTimeMillis();
            this.enabled.set(true);
        }
    }

    /**
     * 暂停租户
     */
    public void suspend() {
        if (status.compareAndSet(TenantStatus.ACTIVE, TenantStatus.SUSPENDED)) {
            this.updatedAt = System.currentTimeMillis();
            this.enabled.set(false);
        }
    }

    /**
     * 恢复租户
     */
    public void resume() {
        if (status.compareAndSet(TenantStatus.SUSPENDED, TenantStatus.ACTIVE)) {
            this.updatedAt = System.currentTimeMillis();
            this.enabled.set(true);
        }
    }

    /**
     * 删除租户（软删除）
     */
    public void delete() {
        status.set(TenantStatus.DELETED);
        this.updatedAt = System.currentTimeMillis();
        this.enabled.set(false);
    }

    /**
     * 启用/禁用
     */
    public void setEnabled(boolean enabled) {
        this.enabled.set(enabled);
        this.updatedAt = System.currentTimeMillis();
    }

    public boolean isEnabled() {
        return enabled.get();
    }

    // ==================== 资源配额检查 ====================

    /**
     * 检查是否有足够的资源
     *
     * @param requested 申请的资源
     * @return 是否足够
     */
    public boolean hasEnoughResources(ResourceUsage requested) {
        return resourceUsage.canAdd(requested, resourceQuota);
    }

    /**
     * 尝试申请资源
     *
     * @param requested 申请的资源
     * @return 是否成功
     */
    public boolean tryAcquireResources(ResourceUsage requested) {
        return resourceUsage.tryAdd(requested, resourceQuota);
    }

    /**
     * 释放资源
     */
    public void releaseResources(ResourceUsage requested) {
        resourceUsage.subtract(requested);
    }

    /**
     * 获取资源使用率
     */
    public ResourceUsage getResourceUsagePercent() {
        return resourceUsage.getPercentage(resourceQuota);
    }

    // ==================== 属性管理 ====================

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
            this.updatedAt = System.currentTimeMillis();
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

    // ==================== 标签管理 ====================

    /**
     * 添加标签
     */
    public void addTag(String tag) {
        if (tag != null && !tag.isEmpty()) {
            tags.add(tag);
            this.updatedAt = System.currentTimeMillis();
        }
    }

    /**
     * 移除标签
     */
    public void removeTag(String tag) {
        if (tag != null) {
            tags.remove(tag);
            this.updatedAt = System.currentTimeMillis();
        }
    }

    /**
     * 检查是否有标签
     */
    public boolean hasTag(String tag) {
        return tag != null && tags.contains(tag);
    }

    /**
     * 获取所有标签
     */
    public Set<String> getTags() {
        return new LinkedHashSet<>(tags);
    }

    // ==================== 过期时间 ====================

    /**
     * 设置过期时间
     */
    public void setExpiresAt(Long expiresAt) {
        this.expiresAt = expiresAt;
        this.updatedAt = System.currentTimeMillis();
    }

    /**
     * 设置过期时间（相对于现在）
     *
     * @param duration 持续时间
     * @param unit     时间单位
     */
    public void setExpiresIn(long duration, java.util.concurrent.TimeUnit unit) {
        this.expiresAt = System.currentTimeMillis() + unit.toMillis(duration);
        this.updatedAt = System.currentTimeMillis();
    }

    // ==================== 构建器 ====================

    /**
     * 创建构建器
     */
    public static Builder builder(String tenantId) {
        return new Builder(tenantId);
    }

    /**
     * 构建器
     */
    public static class Builder {
        private final String tenantId;
        private String name;
        private String code;
        private String description;
        private TenantType type = TenantType.TRIAL;
        private ResourceQuota resourceQuota;
        private ContactInfo contactInfo;
        private Long expiresAt;
        private final Set<String> tags = new LinkedHashSet<>();
        private final Map<String, Object> attributes = new HashMap<>();

        public Builder(String tenantId) {
            this.tenantId = tenantId;
            this.name = tenantId;
            this.code = tenantId.toLowerCase();
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder code(String code) {
            this.code = code;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder type(TenantType type) {
            this.type = type;
            return this;
        }

        public Builder resourceQuota(ResourceQuota quota) {
            this.resourceQuota = quota;
            return this;
        }

        public Builder contactInfo(ContactInfo info) {
            this.contactInfo = info;
            return this;
        }

        public Builder expiresAt(Long expiresAt) {
            this.expiresAt = expiresAt;
            return this;
        }

        public Builder tag(String tag) {
            this.tags.add(tag);
            return this;
        }

        public Builder attribute(String key, Object value) {
            this.attributes.put(key, value);
            return this;
        }

        public Tenant build() {
            Tenant tenant = new Tenant(tenantId, name, code, description, type, resourceQuota, contactInfo);
            tenant.setExpiresAt(expiresAt);
            for (String tag : tags) {
                tenant.addTag(tag);
            }
            for (Map.Entry<String, Object> entry : attributes.entrySet()) {
                tenant.setAttribute(entry.getKey(), entry.getValue());
            }
            return tenant;
        }
    }

    // ==================== 内部类 ====================

    /**
     * 联系人信息
     */
    public static class ContactInfo {
        private String email;
        private String phone;
        private String contactPerson;
        private String company;
        private String address;

        public ContactInfo() {}

        public ContactInfo(String email, String phone, String contactPerson, String company) {
            this.email = email;
            this.phone = phone;
            this.contactPerson = contactPerson;
            this.company = company;
        }

        public String getEmail() { return email; }
        public void setEmail(String email) { this.email = email; }
        public String getPhone() { return phone; }
        public void setPhone(String phone) { this.phone = phone; }
        public String getContactPerson() { return contactPerson; }
        public void setContactPerson(String contactPerson) { this.contactPerson = contactPerson; }
        public String getCompany() { return company; }
        public void setCompany(String company) { this.company = company; }
        public String getAddress() { return address; }
        public void setAddress(String address) { this.address = address; }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Tenant tenant = (Tenant) o;
        return Objects.equals(tenantId, tenant.tenantId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(tenantId);
    }

    @Override
    public String toString() {
        return "Tenant{" +
                "tenantId='" + tenantId + '\'' +
                ", name='" + name + '\'' +
                ", type=" + type +
                ", status=" + status +
                ", enabled=" + enabled +
                '}';
    }
}
