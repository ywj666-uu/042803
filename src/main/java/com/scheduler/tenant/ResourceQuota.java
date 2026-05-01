package com.scheduler.tenant;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 资源配额
 * 
 * <p>定义租户可用的资源上限，包括：</p>
 * <ul>
 *   <li>并发数：最大同时执行的任务数</li>
 *   <li>任务总数：最大可提交的任务数</li>
 *   <li>DAG总数：最大可创建的DAG数</li>
 *   <li>存储配额：最大存储容量（MB）</li>
 *   <li>执行速率：每秒最大执行次数</li>
 *   <li>CPU配额：虚拟CPU数</li>
 *   <li>内存配额：内存大小（MB）</li>
 * </ul>
 */
public class ResourceQuota {

    /** 无限制常量 */
    public static final long UNLIMITED = -1;

    /** 默认并发数 */
    public static final int DEFAULT_MAX_CONCURRENCY = 10;

    /** 默认任务总数 */
    public static final long DEFAULT_MAX_TASKS = 10000;

    /** 默认DAG总数 */
    public static final long DEFAULT_MAX_DAGS = 1000;

    /** 默认存储配额（MB） */
    public static final long DEFAULT_STORAGE_MB = 1000;

    /** 默认执行速率（每秒） */
    public static final double DEFAULT_RATE = 100.0;

    /** 默认CPU配额 */
    public static final int DEFAULT_CPU = 4;

    /** 默认内存配额（MB） */
    public static final int DEFAULT_MEMORY_MB = 4096;

    // ==================== 配额字段 ====================

    /** 最大并发任务数 */
    private final AtomicLong maxConcurrency = new AtomicLong(DEFAULT_MAX_CONCURRENCY);

    /** 最大任务总数（累计） */
    private final AtomicLong maxTasks = new AtomicLong(DEFAULT_MAX_TASKS);

    /** 最大DAG数 */
    private final AtomicLong maxDags = new AtomicLong(DEFAULT_MAX_DAGS);

    /** 存储配额（MB） */
    private final AtomicLong storageQuotaMb = new AtomicLong(DEFAULT_STORAGE_MB);

    /** 执行速率（每秒） */
    private final AtomicLong rateLimit = new AtomicLong((long) (DEFAULT_RATE * 1000)); // 存毫秒级

    /** CPU配额（虚拟核心数） */
    private final AtomicLong cpuQuota = new AtomicLong(DEFAULT_CPU);

    /** 内存配额（MB） */
    private final AtomicLong memoryQuotaMb = new AtomicLong(DEFAULT_MEMORY_MB);

    /** 自定义配额 */
    private final ConcurrentHashMap<String, Long> customQuotas = new ConcurrentHashMap<>();

    /**
     * 默认构造函数
     */
    public ResourceQuota() {}

    /**
     * 构造函数
     */
    public ResourceQuota(long maxConcurrency, long maxTasks, long maxDags,
                         long storageMb, double rate, int cpu, int memoryMb) {
        setMaxConcurrency(maxConcurrency);
        setMaxTasks(maxTasks);
        setMaxDags(maxDags);
        setStorageQuotaMb(storageMb);
        setRateLimit(rate);
        setCpuQuota(cpu);
        setMemoryQuotaMb(memoryMb);
    }

    // ==================== 静态方法 ====================

    /**
     * 获取默认配额
     */
    public static ResourceQuota defaultQuota() {
        return new ResourceQuota();
    }

    /**
     * 获取无限制配额
     */
    public static ResourceQuota unlimited() {
        ResourceQuota quota = new ResourceQuota();
        quota.setMaxConcurrency(UNLIMITED);
        quota.setMaxTasks(UNLIMITED);
        quota.setMaxDags(UNLIMITED);
        quota.setStorageQuotaMb(UNLIMITED);
        quota.setRateLimit(UNLIMITED);
        quota.setCpuQuota(UNLIMITED);
        quota.setMemoryQuotaMb(UNLIMITED);
        return quota;
    }

    /**
     * 试用租户配额
     */
    public static ResourceQuota trialQuota() {
        ResourceQuota quota = new ResourceQuota();
        quota.setMaxConcurrency(5);
        quota.setMaxTasks(1000);
        quota.setMaxDags(100);
        quota.setStorageQuotaMb(100);
        quota.setRateLimit(10.0);
        quota.setCpuQuota(2);
        quota.setMemoryQuotaMb(1024);
        return quota;
    }

    /**
     * 付费租户配额
     */
    public static ResourceQuota paidQuota() {
        ResourceQuota quota = new ResourceQuota();
        quota.setMaxConcurrency(50);
        quota.setMaxTasks(100000);
        quota.setMaxDags(10000);
        quota.setStorageQuotaMb(10000);
        quota.setRateLimit(1000.0);
        quota.setCpuQuota(16);
        quota.setMemoryQuotaMb(32768);
        return quota;
    }

    /**
     * 企业租户配额
     */
    public static ResourceQuota enterpriseQuota() {
        ResourceQuota quota = new ResourceQuota();
        quota.setMaxConcurrency(200);
        quota.setMaxTasks(1000000);
        quota.setMaxDags(100000);
        quota.setStorageQuotaMb(100000);
        quota.setRateLimit(10000.0);
        quota.setCpuQuota(64);
        quota.setMemoryQuotaMb(131072);
        return quota;
    }

    // ==================== Getter/Setter ====================

    public long getMaxConcurrency() { return maxConcurrency.get(); }
    public void setMaxConcurrency(long maxConcurrency) { this.maxConcurrency.set(maxConcurrency); }

    public long getMaxTasks() { return maxTasks.get(); }
    public void setMaxTasks(long maxTasks) { this.maxTasks.set(maxTasks); }

    public long getMaxDags() { return maxDags.get(); }
    public void setMaxDags(long maxDags) { this.maxDags.set(maxDags); }

    public long getStorageQuotaMb() { return storageQuotaMb.get(); }
    public void setStorageQuotaMb(long storageMb) { this.storageQuotaMb.set(storageMb); }

    public double getRateLimit() { return rateLimit.get() / 1000.0; }
    public void setRateLimit(double rate) { 
        if (rate == UNLIMITED) {
            this.rateLimit.set(UNLIMITED);
        } else {
            this.rateLimit.set((long) (rate * 1000));
        }
    }

    public long getCpuQuota() { return cpuQuota.get(); }
    public void setCpuQuota(long cpu) { this.cpuQuota.set(cpu); }

    public long getMemoryQuotaMb() { return memoryQuotaMb.get(); }
    public void setMemoryQuotaMb(long memoryMb) { this.memoryQuotaMb.set(memoryMb); }

    // ==================== 自定义配额 ====================

    /**
     * 设置自定义配额
     */
    public void setCustomQuota(String key, long value) {
        if (key != null) {
            customQuotas.put(key, value);
        }
    }

    /**
     * 获取自定义配额
     */
    public long getCustomQuota(String key, long defaultValue) {
        Long value = customQuotas.get(key);
        return value != null ? value : defaultValue;
    }

    /**
     * 移除自定义配额
     */
    public void removeCustomQuota(String key) {
        customQuotas.remove(key);
    }

    // ==================== 检查方法 ====================

    /**
     * 检查是否有足够的配额
     *
     * @param usage  已使用的资源
     * @param amount 申请的资源
     * @param quota  总配额
     * @return 是否足够
     */
    public static boolean hasEnough(long usage, long amount, long quota) {
        if (quota == UNLIMITED) {
            return true;
        }
        return usage + amount <= quota;
    }

    /**
     * 检查并发数是否足够
     */
    public boolean canAddConcurrency(long currentUsage, long amount) {
        return hasEnough(currentUsage, amount, maxConcurrency.get());
    }

    /**
     * 检查任务数是否足够
     */
    public boolean canAddTasks(long currentUsage, long amount) {
        return hasEnough(currentUsage, amount, maxTasks.get());
    }

    /**
     * 检查DAG数是否足够
     */
    public boolean canAddDags(long currentUsage, long amount) {
        return hasEnough(currentUsage, amount, maxDags.get());
    }

    /**
     * 检查存储是否足够
     */
    public boolean canAddStorage(long currentUsageMb, long amountMb) {
        return hasEnough(currentUsageMb, amountMb, storageQuotaMb.get());
    }

    /**
     * 检查CPU是否足够
     */
    public boolean canAddCpu(long currentUsage, long amount) {
        return hasEnough(currentUsage, amount, cpuQuota.get());
    }

    /**
     * 检查内存是否足够
     */
    public boolean canAddMemory(long currentUsageMb, long amountMb) {
        return hasEnough(currentUsageMb, amountMb, memoryQuotaMb.get());
    }

    // ==================== 构建器 ====================

    /**
     * 创建构建器
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 构建器
     */
    public static class Builder {
        private Long maxConcurrency;
        private Long maxTasks;
        private Long maxDags;
        private Long storageMb;
        private Double rate;
        private Long cpu;
        private Long memoryMb;

        public Builder maxConcurrency(long maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
            return this;
        }

        public Builder maxTasks(long maxTasks) {
            this.maxTasks = maxTasks;
            return this;
        }

        public Builder maxDags(long maxDags) {
            this.maxDags = maxDags;
            return this;
        }

        public Builder storageMb(long storageMb) {
            this.storageMb = storageMb;
            return this;
        }

        public Builder rate(double rate) {
            this.rate = rate;
            return this;
        }

        public Builder cpu(long cpu) {
            this.cpu = cpu;
            return this;
        }

        public Builder memoryMb(long memoryMb) {
            this.memoryMb = memoryMb;
            return this;
        }

        public Builder unlimited() {
            this.maxConcurrency = UNLIMITED;
            this.maxTasks = UNLIMITED;
            this.maxDags = UNLIMITED;
            this.storageMb = UNLIMITED;
            this.cpu = UNLIMITED;
            this.memoryMb = UNLIMITED;
            return this;
        }

        public ResourceQuota build() {
            ResourceQuota quota = new ResourceQuota();
            if (maxConcurrency != null) quota.setMaxConcurrency(maxConcurrency);
            if (maxTasks != null) quota.setMaxTasks(maxTasks);
            if (maxDags != null) quota.setMaxDags(maxDags);
            if (storageMb != null) quota.setStorageQuotaMb(storageMb);
            if (rate != null) quota.setRateLimit(rate);
            if (cpu != null) quota.setCpuQuota(cpu);
            if (memoryMb != null) quota.setMemoryQuotaMb(memoryMb);
            return quota;
        }
    }

    @Override
    public String toString() {
        return "ResourceQuota{" +
                "maxConcurrency=" + maxConcurrency +
                ", maxTasks=" + maxTasks +
                ", maxDags=" + maxDags +
                ", storage=" + storageQuotaMb + "MB" +
                ", rate=" + getRateLimit() + "/sec" +
                ", cpu=" + cpuQuota +
                ", memory=" + memoryQuotaMb + "MB" +
                '}';
    }
}
