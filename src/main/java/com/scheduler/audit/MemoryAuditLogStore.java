package com.scheduler.audit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

/**
 * 内存审计日志存储实现
 * 
 * <p>在内存中存储审计日志，特性：</p>
 * <ul>
 *   <li>线程安全的并发访问</li>
 *   <li>多维度索引（按租户、按类型、按级别、按用户）</li>
 *   <li>自动清理旧日志（超过容量或超过保留时间）</li>
 *   <li>支持高效的查询操作</li>
 * </ul>
 */
public class MemoryAuditLogStore implements AuditLogStore {
    private static final Logger logger = LoggerFactory.getLogger(MemoryAuditLogStore.class);

    /** 默认最大容量 */
    public static final int DEFAULT_MAX_CAPACITY = 100000;

    /** 默认保留时间（毫秒）- 7天 */
    public static final long DEFAULT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000L;

    /** 所有日志（按ID索引） */
    private final ConcurrentHashMap<String, AuditLogEntry> entriesById = new ConcurrentHashMap<>();

    /** 按租户索引 */
    private final ConcurrentHashMap<String, Deque<AuditLogEntry>> entriesByTenant = new ConcurrentHashMap<>();

    /** 按类型索引 */
    private final ConcurrentHashMap<AuditLogType, Deque<AuditLogEntry>> entriesByType = new ConcurrentHashMap<>();

    /** 按级别索引 */
    private final ConcurrentHashMap<AuditLogLevel, Deque<AuditLogEntry>> entriesByLevel = new ConcurrentHashMap<>();

    /** 按用户索引 */
    private final ConcurrentHashMap<String, Deque<AuditLogEntry>> entriesByUser = new ConcurrentHashMap<>();

    /** 按时间顺序存储 */
    private final ConcurrentLinkedDeque<AuditLogEntry> entriesByTime = new ConcurrentLinkedDeque<>();

    /** 读写锁 */
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    /** 最大容量 */
    private final int maxCapacity;

    /** 保留时间（毫秒） */
    private final long retentionMs;

    /** 统计信息 */
    private final AtomicLong totalStored = new AtomicLong(0);
    private final AtomicLong totalPurged = new AtomicLong(0);

    /**
     * 默认构造函数
     */
    public MemoryAuditLogStore() {
        this(DEFAULT_MAX_CAPACITY, DEFAULT_RETENTION_MS);
    }

    /**
     * 构造函数
     *
     * @param maxCapacity  最大容量
     * @param retentionMs  保留时间（毫秒）
     */
    public MemoryAuditLogStore(int maxCapacity, long retentionMs) {
        this.maxCapacity = maxCapacity;
        this.retentionMs = retentionMs;

        // 初始化类型索引
        for (AuditLogType type : AuditLogType.values()) {
            entriesByType.put(type, new ConcurrentLinkedDeque<>());
        }

        // 初始化级别索引
        for (AuditLogLevel level : AuditLogLevel.values()) {
            entriesByLevel.put(level, new ConcurrentLinkedDeque<>());
        }

        logger.info("MemoryAuditLogStore initialized: maxCapacity={}, retentionMs={}", 
            maxCapacity, retentionMs);
    }

    // ==================== 存储 ====================

    @Override
    public boolean store(AuditLogEntry entry) {
        if (entry == null) {
            return false;
        }

        lock.writeLock().lock();
        try {
            // 检查容量，如有必要清理旧日志
            if (entriesById.size() >= maxCapacity) {
                purgeOldEntries(maxCapacity / 10);
            }

            // 存储到主索引
            entriesById.put(entry.getId(), entry);

            // 存储到时间索引
            entriesByTime.addLast(entry);

            // 存储到租户索引
            if (entry.getTenantId() != null) {
                entriesByTenant.computeIfAbsent(entry.getTenantId(), k -> new ConcurrentLinkedDeque<>())
                    .addLast(entry);
            }

            // 存储到类型索引
            Deque<AuditLogEntry> typeDeque = entriesByType.get(entry.getType());
            if (typeDeque != null) {
                typeDeque.addLast(entry);
            }

            // 存储到级别索引（及更高等级的级别）
            for (AuditLogLevel level : AuditLogLevel.values()) {
                if (level.getValue() <= entry.getLevel().getValue()) {
                    Deque<AuditLogEntry> levelDeque = entriesByLevel.get(level);
                    if (levelDeque != null) {
                        levelDeque.addLast(entry);
                    }
                }
            }

            // 存储到用户索引
            if (entry.getUserId() != null) {
                entriesByUser.computeIfAbsent(entry.getUserId(), k -> new ConcurrentLinkedDeque<>())
                    .addLast(entry);
            }

            totalStored.incrementAndGet();

            return true;

        } finally {
            lock.writeLock().unlock();
        }
    }

    // ==================== 查询 ====================

    @Override
    public AuditLogEntry getById(String id) {
        if (id == null) {
            return null;
        }
        return entriesById.get(id);
    }

    @Override
    public List<AuditLogEntry> getByTenant(String tenantId, int limit) {
        if (tenantId == null) {
            return List.of();
        }

        Deque<AuditLogEntry> deque = entriesByTenant.get(tenantId);
        if (deque == null) {
            return List.of();
        }

        lock.readLock().lock();
        try {
            return deque.stream()
                .skip(Math.max(0, deque.size() - limit))
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<AuditLogEntry> getByType(AuditLogType type, int limit) {
        if (type == null) {
            return List.of();
        }

        Deque<AuditLogEntry> deque = entriesByType.get(type);
        if (deque == null) {
            return List.of();
        }

        lock.readLock().lock();
        try {
            return deque.stream()
                .skip(Math.max(0, deque.size() - limit))
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<AuditLogEntry> getByLevel(AuditLogLevel minLevel, int limit) {
        if (minLevel == null) {
            return List.of();
        }

        Deque<AuditLogEntry> deque = entriesByLevel.get(minLevel);
        if (deque == null) {
            return List.of();
        }

        lock.readLock().lock();
        try {
            return deque.stream()
                .skip(Math.max(0, deque.size() - limit))
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<AuditLogEntry> getByUser(String userId, int limit) {
        if (userId == null) {
            return List.of();
        }

        Deque<AuditLogEntry> deque = entriesByUser.get(userId);
        if (deque == null) {
            return List.of();
        }

        lock.readLock().lock();
        try {
            return deque.stream()
                .skip(Math.max(0, deque.size() - limit))
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<AuditLogEntry> getByTimeRange(long startTime, long endTime, int limit) {
        lock.readLock().lock();
        try {
            return entriesByTime.stream()
                .filter(e -> e.getTimestamp() >= startTime && e.getTimestamp() <= endTime)
                .limit(limit)
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public List<AuditLogEntry> query(Query query) {
        if (query == null) {
            return List.of();
        }

        lock.readLock().lock();
        try {
            return entriesByTime.stream()
                .filter(e -> matchesQuery(e, query))
                .sorted(query.isOrderByTimeDesc() ? 
                    Comparator.comparingLong(AuditLogEntry::getTimestamp).reversed() :
                    Comparator.comparingLong(AuditLogEntry::getTimestamp))
                .skip(query.getOffset())
                .limit(query.getLimit())
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public long count(Query query) {
        if (query == null) {
            return entriesById.size();
        }

        lock.readLock().lock();
        try {
            return entriesByTime.stream()
                .filter(e -> matchesQuery(e, query))
                .count();
        } finally {
            lock.readLock().unlock();
        }
    }

    // ==================== 清理 ====================

    @Override
    public long purge(long beforeTime) {
        lock.writeLock().lock();
        try {
            long count = 0;
            
            // 从时间队列中移除旧的
            Iterator<AuditLogEntry> iter = entriesByTime.iterator();
            while (iter.hasNext()) {
                AuditLogEntry entry = iter.next();
                if (entry.getTimestamp() < beforeTime) {
                    // 从所有索引中移除
                    entriesById.remove(entry.getId());
                    if (entry.getTenantId() != null) {
                        Deque<AuditLogEntry> tenantDeque = entriesByTenant.get(entry.getTenantId());
                        if (tenantDeque != null) {
                            tenantDeque.remove(entry);
                        }
                    }
                    Deque<AuditLogEntry> typeDeque = entriesByType.get(entry.getType());
                    if (typeDeque != null) {
                        typeDeque.remove(entry);
                    }
                    for (AuditLogLevel level : AuditLogLevel.values()) {
                        Deque<AuditLogEntry> levelDeque = entriesByLevel.get(level);
                        if (levelDeque != null) {
                            levelDeque.remove(entry);
                        }
                    }
                    if (entry.getUserId() != null) {
                        Deque<AuditLogEntry> userDeque = entriesByUser.get(entry.getUserId());
                        if (userDeque != null) {
                            userDeque.remove(entry);
                        }
                    }
                    
                    iter.remove();
                    count++;
                }
            }

            totalPurged.addAndGet(count);
            logger.debug("Purged {} audit log entries", count);
            return count;

        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 清理旧条目（按数量）
     */
    private void purgeOldEntries(int count) {
        if (count <= 0 || entriesByTime.isEmpty()) {
            return;
        }

        long oldestTime = System.currentTimeMillis() - retentionMs;
        
        // 先按时间清理
        long purged = purge(oldestTime);
        
        // 如果还不够，再按数量清理
        if (purged < count && entriesById.size() > maxCapacity) {
            int needToPurge = entriesById.size() - maxCapacity + count;
            for (int i = 0; i < needToPurge && !entriesByTime.isEmpty(); i++) {
                AuditLogEntry entry = entriesByTime.pollFirst();
                if (entry != null) {
                    entriesById.remove(entry.getId());
                    totalPurged.incrementAndGet();
                }
            }
        }
    }

    // ==================== 辅助方法 ====================

    /**
     * 检查条目是否匹配查询条件
     */
    private boolean matchesQuery(AuditLogEntry entry, Query query) {
        if (query.getTenantId() != null && !query.getTenantId().equals(entry.getTenantId())) {
            return false;
        }
        if (query.getUserId() != null && !query.getUserId().equals(entry.getUserId())) {
            return false;
        }
        if (query.getType() != null && query.getType() != entry.getType()) {
            return false;
        }
        if (query.getMinLevel() != null && query.getMinLevel().getValue() > entry.getLevel().getValue()) {
            return false;
        }
        if (query.getStartTime() != null && entry.getTimestamp() < query.getStartTime()) {
            return false;
        }
        if (query.getEndTime() != null && entry.getTimestamp() > query.getEndTime()) {
            return false;
        }
        if (query.getObjectId() != null && !query.getObjectId().equals(entry.getObjectId())) {
            return false;
        }
        if (query.getObjectType() != null && !query.getObjectType().equals(entry.getObjectType())) {
            return false;
        }
        if (query.getSuccess() != null && query.getSuccess() != entry.isSuccess()) {
            return false;
        }
        return true;
    }

    // ==================== 统计 ====================

    /**
     * 获取当前存储的日志数量
     */
    public int size() {
        return entriesById.size();
    }

    /**
     * 获取总存储数量
     */
    public long getTotalStored() {
        return totalStored.get();
    }

    /**
     * 获取总清理数量
     */
    public long getTotalPurged() {
        return totalPurged.get();
    }

    /**
     * 清空所有日志
     */
    public void clear() {
        lock.writeLock().lock();
        try {
            entriesById.clear();
            entriesByTenant.clear();
            entriesByTime.clear();
            entriesByUser.clear();
            
            for (Deque<AuditLogEntry> deque : entriesByType.values()) {
                deque.clear();
            }
            for (Deque<AuditLogEntry> deque : entriesByLevel.values()) {
                deque.clear();
            }
            
            logger.info("MemoryAuditLogStore cleared");
        } finally {
            lock.writeLock().unlock();
        }
    }
}
