package com.scheduler.tenant;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 资源使用情况
 * 
 * <p>跟踪租户当前使用的资源量，包括：</p>
 * <ul>
 *   <li>并发任务数</li>
 *   <li>累计任务数</li>
 *   <li>DAG数</li>
 *   <li>存储使用量</li>
 *   <li>CPU使用量</li>
 *   <li>内存使用量</li>
 * </ul>
 */
public class ResourceUsage {

    /** 当前并发任务数 */
    private final AtomicLong concurrentTasks = new AtomicLong(0);

    /** 累计提交任务数 */
    private final AtomicLong totalTasks = new AtomicLong(0);

    /** 当前DAG数 */
    private final AtomicLong dagCount = new AtomicLong(0);

    /** 存储使用量（MB） */
    private final AtomicLong storageUsedMb = new AtomicLong(0);

    /** CPU使用量（虚拟核心数*100） */
    private final AtomicLong cpuUsed = new AtomicLong(0);

    /** 内存使用量（MB） */
    private final AtomicLong memoryUsedMb = new AtomicLong(0);

    /** 自定义资源使用 */
    private final ConcurrentHashMap<String, AtomicLong> customUsage = new ConcurrentHashMap<>();

    /**
     * 默认构造函数
     */
    public ResourceUsage() {}

    /**
     * 构造函数
     */
    public ResourceUsage(long concurrentTasks, long totalTasks, long dagCount,
                         long storageMb, long cpu, long memoryMb) {
        this.concurrentTasks.set(concurrentTasks);
        this.totalTasks.set(totalTasks);
        this.dagCount.set(dagCount);
        this.storageUsedMb.set(storageMb);
        this.cpuUsed.set(cpu);
        this.memoryUsedMb.set(memoryMb);
    }

    // ==================== Getter ====================

    public long getConcurrentTasks() { return concurrentTasks.get(); }
    public long getTotalTasks() { return totalTasks.get(); }
    public long getDagCount() { return dagCount.get(); }
    public long getStorageUsedMb() { return storageUsedMb.get(); }
    public long getCpuUsed() { return cpuUsed.get(); }
    public long getMemoryUsedMb() { return memoryUsedMb.get(); }

    // ==================== 增加/减少 ====================

    /**
     * 增加并发任务数
     */
    public long incrementConcurrentTasks() {
        return concurrentTasks.incrementAndGet();
    }

    /**
     * 减少并发任务数
     */
    public long decrementConcurrentTasks() {
        return concurrentTasks.decrementAndGet();
    }

    /**
     * 增加累计任务数
     */
    public long addTotalTasks(long delta) {
        return totalTasks.addAndGet(delta);
    }

    /**
     * 增加DAG数
     */
    public long incrementDagCount() {
        return dagCount.incrementAndGet();
    }

    /**
     * 减少DAG数
     */
    public long decrementDagCount() {
        return dagCount.decrementAndGet();
    }

    /**
     * 增加存储使用
     */
    public long addStorage(long mb) {
        return storageUsedMb.addAndGet(mb);
    }

    /**
     * 减少存储使用
     */
    public long subtractStorage(long mb) {
        return storageUsedMb.addAndGet(-mb);
    }

    /**
     * 增加CPU使用
     */
    public long addCpu(long cpu) {
        return cpuUsed.addAndGet(cpu);
    }

    /**
     * 减少CPU使用
     */
    public long subtractCpu(long cpu) {
        return cpuUsed.addAndGet(-cpu);
    }

    /**
     * 增加内存使用
     */
    public long addMemory(long mb) {
        return memoryUsedMb.addAndGet(mb);
    }

    /**
     * 减少内存使用
     */
    public long subtractMemory(long mb) {
        return memoryUsedMb.addAndGet(-mb);
    }

    // ==================== 批量操作 ====================

    /**
     * 增加资源使用
     */
    public void add(ResourceUsage other) {
        if (other != null) {
            this.concurrentTasks.addAndGet(other.concurrentTasks.get());
            this.totalTasks.addAndGet(other.totalTasks.get());
            this.dagCount.addAndGet(other.dagCount.get());
            this.storageUsedMb.addAndGet(other.storageUsedMb.get());
            this.cpuUsed.addAndGet(other.cpuUsed.get());
            this.memoryUsedMb.addAndGet(other.memoryUsedMb.get());
        }
    }

    /**
     * 减少资源使用
     */
    public void subtract(ResourceUsage other) {
        if (other != null) {
            this.concurrentTasks.addAndGet(-other.concurrentTasks.get());
            this.totalTasks.addAndGet(-other.totalTasks.get());
            this.dagCount.addAndGet(-other.dagCount.get());
            this.storageUsedMb.addAndGet(-other.storageUsedMb.get());
            this.cpuUsed.addAndGet(-other.cpuUsed.get());
            this.memoryUsedMb.addAndGet(-other.memoryUsedMb.get());
        }
    }

    /**
     * 尝试增加资源（检查配额）
     *
     * @param delta  要增加的资源
     * @param quota  配额
     * @return 是否成功
     */
    public boolean tryAdd(ResourceUsage delta, ResourceQuota quota) {
        if (!canAdd(delta, quota)) {
            return false;
        }
        add(delta);
        return true;
    }

    /**
     * 检查是否可以增加资源
     */
    public boolean canAdd(ResourceUsage delta, ResourceQuota quota) {
        if (delta == null || quota == null) {
            return true;
        }

        return quota.canAddConcurrency(this.concurrentTasks.get(), delta.concurrentTasks.get())
            && quota.canAddTasks(this.totalTasks.get(), delta.totalTasks.get())
            && quota.canAddDags(this.dagCount.get(), delta.dagCount.get())
            && quota.canAddStorage(this.storageUsedMb.get(), delta.storageUsedMb.get())
            && quota.canAddCpu(this.cpuUsed.get(), delta.cpuUsed.get())
            && quota.canAddMemory(this.memoryUsedMb.get(), delta.memoryUsedMb.get());
    }

    // ==================== 使用率计算 ====================

    /**
     * 计算使用百分比
     */
    public ResourceUsage getPercentage(ResourceQuota quota) {
        ResourceUsage result = new ResourceUsage();
        
        if (quota == null) {
            return result;
        }

        result.concurrentTasks.set(calculatePercentage(this.concurrentTasks.get(), quota.getMaxConcurrency()));
        result.totalTasks.set(calculatePercentage(this.totalTasks.get(), quota.getMaxTasks()));
        result.dagCount.set(calculatePercentage(this.dagCount.get(), quota.getMaxDags()));
        result.storageUsedMb.set(calculatePercentage(this.storageUsedMb.get(), quota.getStorageQuotaMb()));
        result.cpuUsed.set(calculatePercentage(this.cpuUsed.get(), quota.getCpuQuota()));
        result.memoryUsedMb.set(calculatePercentage(this.memoryUsedMb.get(), quota.getMemoryQuotaMb()));

        return result;
    }

    /**
     * 计算百分比
     */
    private long calculatePercentage(long used, long quota) {
        if (quota == ResourceQuota.UNLIMITED || quota <= 0) {
            return 0;
        }
        return (used * 100) / quota;
    }

    /**
     * 获取最高使用率
     */
    public long getMaxPercentage(ResourceQuota quota) {
        ResourceUsage percentage = getPercentage(quota);
        long max = 0;
        max = Math.max(max, percentage.concurrentTasks.get());
        max = Math.max(max, percentage.totalTasks.get());
        max = Math.max(max, percentage.dagCount.get());
        max = Math.max(max, percentage.storageUsedMb.get());
        max = Math.max(max, percentage.cpuUsed.get());
        max = Math.max(max, percentage.memoryUsedMb.get());
        return max;
    }

    /**
     * 检查是否超过警戒值
     */
    public boolean isOverThreshold(ResourceQuota quota, long thresholdPercent) {
        return getMaxPercentage(quota) >= thresholdPercent;
    }

    // ==================== 重置 ====================

    /**
     * 重置所有使用量
     */
    public void reset() {
        this.concurrentTasks.set(0);
        this.totalTasks.set(0);
        this.dagCount.set(0);
        this.storageUsedMb.set(0);
        this.cpuUsed.set(0);
        this.memoryUsedMb.set(0);
        this.customUsage.clear();
    }

    // ==================== 自定义资源 ====================

    /**
     * 增加自定义资源
     */
    public long addCustom(String key, long delta) {
        AtomicLong usage = customUsage.computeIfAbsent(key, k -> new AtomicLong(0));
        return usage.addAndGet(delta);
    }

    /**
     * 获取自定义资源
     */
    public long getCustom(String key, long defaultValue) {
        AtomicLong usage = customUsage.get(key);
        return usage != null ? usage.get() : defaultValue;
    }

    // ==================== 复制 ====================

    /**
     * 创建副本
     */
    public ResourceUsage copy() {
        ResourceUsage copy = new ResourceUsage();
        copy.concurrentTasks.set(this.concurrentTasks.get());
        copy.totalTasks.set(this.totalTasks.get());
        copy.dagCount.set(this.dagCount.get());
        copy.storageUsedMb.set(this.storageUsedMb.get());
        copy.cpuUsed.set(this.cpuUsed.get());
        copy.memoryUsedMb.set(this.memoryUsedMb.get());
        for (java.util.Map.Entry<String, AtomicLong> entry : customUsage.entrySet()) {
            copy.customUsage.put(entry.getKey(), new AtomicLong(entry.getValue().get()));
        }
        return copy;
    }

    @Override
    public String toString() {
        return "ResourceUsage{" +
                "concurrent=" + concurrentTasks +
                ", totalTasks=" + totalTasks +
                ", dags=" + dagCount +
                ", storage=" + storageUsedMb + "MB" +
                ", cpu=" + cpuUsed +
                ", memory=" + memoryUsedMb + "MB" +
                '}';
    }
}
