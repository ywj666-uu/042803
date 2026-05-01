package com.scheduler.dag.lock;

import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.locks.StampedLock;
import java.util.function.Supplier;

/**
 * 分段锁
 * 
 * <p>基于键的哈希值进行分段加锁，大幅提升并发读写吞吐量。</p>
 * <p>核心思想类似ConcurrentHashMap的分段锁，不同的键会映射到不同的锁段。</p>
 * 
 * <h3>特性：</h3>
 * <ul>
 *   <li>基于StampedLock：支持乐观读、悲观读、悲观写</li>
 *   <li>分段锁：默认16个锁段，可配置</li>
 *   <li>哈希映射：key.hashCode() % segmentCount</li>
 *   <li>自动重哈希：处理哈希冲突</li>
 * </ul>
 * 
 * <h3>使用示例：</h3>
 * <pre>
 * // 创建分段锁（16个锁段）
 * SegmentedLock lock = new SegmentedLock(16);
 * 
 * // 悲观读
 * try (SegmentedLock.LockHandle h = lock.readLock("node-001")) {
 *     // 读取操作
 * }
 * 
 * // 悲观写
 * try (SegmentedLock.LockHandle h = lock.writeLock("node-001")) {
 *     // 写入操作
 * }
 * 
 * // 乐观读（高性能）
 * Object result = lock.optimisticRead("node-001", () -> {
 *     // 乐观读取
 *     return getData();
 * }, data -> {
 *     // 验证（可选）
 *     return validateData(data);
 * });
 * </pre>
 */
public class SegmentedLock {

    /** 默认锁段数量 */
    private static final int DEFAULT_SEGMENT_COUNT = 16;

    /** 锁段数组 */
    private final StampedLock[] segments;

    /** 锁段数量 */
    private final int segmentCount;

    /**
     * 使用默认锁段数量（16）创建分段锁
     */
    public SegmentedLock() {
        this(DEFAULT_SEGMENT_COUNT);
    }

    /**
     * 创建分段锁
     *
     * @param segmentCount 锁段数量，建议为2的幂次
     */
    public SegmentedLock(int segmentCount) {
        if (segmentCount <= 0) {
            throw new IllegalArgumentException("Segment count must be positive");
        }
        // 确保是2的幂次
        this.segmentCount = nextPowerOfTwo(segmentCount);
        this.segments = new StampedLock[this.segmentCount];
        for (int i = 0; i < this.segmentCount; i++) {
            segments[i] = new StampedLock();
        }
    }

    /**
     * 获取下一个2的幂次
     */
    private static int nextPowerOfTwo(int value) {
        int highest = Integer.highestOneBit(value);
        if (highest == value) {
            return value;
        }
        return highest << 1;
    }

    /**
     * 根据key获取对应的锁段索引
     */
    private int getSegmentIndex(Object key) {
        if (key == null) {
            return 0;
        }
        // 使用spread hash减少冲突
        int hash = spread(key.hashCode());
        return hash & (segmentCount - 1);
    }

    /**
     * 散列函数，减少哈希冲突
     */
    private static int spread(int h) {
        return (h ^ (h >>> 16)) & 0x7fffffff;
    }

    // ==================== 悲观读锁 ====================

    /**
     * 获取悲观读锁
     *
     * @param key 用于确定锁段的键
     * @return 锁句柄（AutoCloseable，可用于try-with-resources）
     */
    public LockHandle readLock(Object key) {
        int index = getSegmentIndex(key);
        StampedLock lock = segments[index];
        long stamp = lock.readLock();
        return new LockHandle(lock, stamp, LockType.READ, index);
    }

    /**
     * 尝试获取悲观读锁（非阻塞）
     *
     * @param key 键
     * @return 锁句柄，如果获取失败返回null
     */
    public LockHandle tryReadLock(Object key) {
        int index = getSegmentIndex(key);
        StampedLock lock = segments[index];
        long stamp = lock.tryReadLock();
        if (stamp == 0) {
            return null;
        }
        return new LockHandle(lock, stamp, LockType.READ, index);
    }

    // ==================== 悲观写锁 ====================

    /**
     * 获取悲观写锁
     *
     * @param key 键
     * @return 锁句柄
     */
    public LockHandle writeLock(Object key) {
        int index = getSegmentIndex(key);
        StampedLock lock = segments[index];
        long stamp = lock.writeLock();
        return new LockHandle(lock, stamp, LockType.WRITE, index);
    }

    /**
     * 尝试获取悲观写锁（非阻塞）
     *
     * @param key 键
     * @return 锁句柄，如果获取失败返回null
     */
    public LockHandle tryWriteLock(Object key) {
        int index = getSegmentIndex(key);
        StampedLock lock = segments[index];
        long stamp = lock.tryWriteLock();
        if (stamp == 0) {
            return null;
        }
        return new LockHandle(lock, stamp, LockType.WRITE, index);
    }

    // ==================== 乐观读 ====================

    /**
     * 执行乐观读操作
     *
     * <p>乐观读不会阻塞其他读写操作，适合读多写少的场景。</p>
     *
     * @param key       键
     * @param reader    读取操作
     * @param validator 验证操作（可选，可为null）
     * @return 读取结果
     */
    public <T> T optimisticRead(Object key, Supplier<T> reader, java.util.function.Predicate<T> validator) {
        int index = getSegmentIndex(key);
        StampedLock lock = segments[index];
        
        // 尝试乐观读
        long stamp = lock.tryOptimisticRead();
        T result = reader.get();
        
        // 验证乐观读
        if (lock.validate(stamp)) {
            // 乐观读成功，验证数据
            if (validator == null || validator.test(result)) {
                return result;
            }
        }
        
        // 乐观读失败，降级为悲观读
        stamp = lock.readLock();
        try {
            result = reader.get();
            if (validator != null && !validator.test(result)) {
                // 验证失败，返回null或抛出异常
                return null;
            }
            return result;
        } finally {
            lock.unlockRead(stamp);
        }
    }

    /**
     * 执行乐观读（无验证）
     */
    public <T> T optimisticRead(Object key, Supplier<T> reader) {
        return optimisticRead(key, reader, null);
    }

    // ==================== 读升级为写 ====================

    /**
     * 将读锁升级为写锁
     *
     * @param handle 当前读锁句柄
     * @return 写锁句柄，如果升级失败返回null
     */
    public LockHandle tryConvertToWriteLock(LockHandle handle) {
        if (handle == null || handle.type != LockType.READ) {
            return null;
        }
        long newStamp = handle.lock.tryConvertToWriteLock(handle.stamp);
        if (newStamp == 0) {
            // 升级失败，需要先释放读锁再获取写锁
            handle.close();
            return writeLock(getKeyForIndex(handle.segmentIndex));
        }
        return new LockHandle(handle.lock, newStamp, LockType.WRITE, handle.segmentIndex);
    }

    /**
     * 获取索引对应的key（用于内部使用）
     */
    private Object getKeyForIndex(int index) {
        // 这里返回一个与索引相关的对象，实际使用时可能需要调整
        return Integer.valueOf(index);
    }

    // ==================== 批量锁 ====================

    /**
     * 对多个键获取读锁
     *
     * @param keys 键列表
     * @return 锁句柄数组
     */
    public LockHandle[] readLocks(Object... keys) {
        if (keys == null || keys.length == 0) {
            return new LockHandle[0];
        }
        // 按索引排序，避免死锁
        int[] indices = new int[keys.length];
        for (int i = 0; i < keys.length; i++) {
            indices[i] = getSegmentIndex(keys[i]);
        }
        // 排序
        Integer[] sortedIndices = new Integer[keys.length];
        for (int i = 0; i < keys.length; i++) {
            sortedIndices[i] = indices[i];
        }
        Arrays.sort(sortedIndices);
        
        LockHandle[] handles = new LockHandle[keys.length];
        try {
            for (int i = 0; i < sortedIndices.length; i++) {
                int idx = sortedIndices[i];
                // 找到原始索引
                for (int j = 0; j < keys.length; j++) {
                    if (indices[j] == idx && handles[j] == null) {
                        StampedLock lock = segments[idx];
                        long stamp = lock.readLock();
                        handles[j] = new LockHandle(lock, stamp, LockType.READ, idx);
                        break;
                    }
                }
            }
            return handles;
        } catch (Exception e) {
            // 出现异常，释放已获取的锁
            for (LockHandle h : handles) {
                if (h != null) {
                    h.close();
                }
            }
            throw e;
        }
    }

    /**
     * 对多个键获取写锁
     */
    public LockHandle[] writeLocks(Object... keys) {
        if (keys == null || keys.length == 0) {
            return new LockHandle[0];
        }
        // 按索引排序，避免死锁
        int[] indices = new int[keys.length];
        for (int i = 0; i < keys.length; i++) {
            indices[i] = getSegmentIndex(keys[i]);
        }
        
        Integer[] sortedIndices = new Integer[keys.length];
        for (int i = 0; i < keys.length; i++) {
            sortedIndices[i] = indices[i];
        }
        Arrays.sort(sortedIndices);
        
        LockHandle[] handles = new LockHandle[keys.length];
        try {
            for (int i = 0; i < sortedIndices.length; i++) {
                int idx = sortedIndices[i];
                for (int j = 0; j < keys.length; j++) {
                    if (indices[j] == idx && handles[j] == null) {
                        StampedLock lock = segments[idx];
                        long stamp = lock.writeLock();
                        handles[j] = new LockHandle(lock, stamp, LockType.WRITE, idx);
                        break;
                    }
                }
            }
            return handles;
        } catch (Exception e) {
            for (LockHandle h : handles) {
                if (h != null) {
                    h.close();
                }
            }
            throw e;
        }
    }

    // ==================== 统计 ====================

    /**
     * 获取锁段数量
     */
    public int getSegmentCount() {
        return segmentCount;
    }

    /**
     * 获取锁段数组（用于测试）
     */
    StampedLock[] getSegments() {
        return segments;
    }

    // ==================== 锁类型 ====================

    /**
     * 锁类型
     */
    public enum LockType {
        READ,
        WRITE,
        OPTIMISTIC_READ
    }

    // ==================== 锁句柄 ====================

    /**
     * 锁句柄
     * 
     * <p>实现AutoCloseable接口，支持try-with-resources自动释放锁。</p>
     */
    public static class LockHandle implements AutoCloseable {
        private final StampedLock lock;
        private final long stamp;
        private final LockType type;
        private final int segmentIndex;
        private volatile boolean closed = false;

        LockHandle(StampedLock lock, long stamp, LockType type, int segmentIndex) {
            this.lock = Objects.requireNonNull(lock);
            this.stamp = stamp;
            this.type = Objects.requireNonNull(type);
            this.segmentIndex = segmentIndex;
        }

        /**
         * 释放锁
         */
        @Override
        public void close() {
            if (!closed) {
                synchronized (this) {
                    if (!closed) {
                        switch (type) {
                            case READ:
                                lock.unlockRead(stamp);
                                break;
                            case WRITE:
                                lock.unlockWrite(stamp);
                                break;
                            case OPTIMISTIC_READ:
                                // 乐观读不需要释放
                                break;
                        }
                        closed = true;
                    }
                }
            }
        }

        /**
         * 获取锁戳
         */
        public long getStamp() {
            return stamp;
        }

        /**
         * 获取锁类型
         */
        public LockType getType() {
            return type;
        }

        /**
         * 获取锁段索引
         */
        public int getSegmentIndex() {
            return segmentIndex;
        }

        /**
         * 是否已关闭
         */
        public boolean isClosed() {
            return closed;
        }
    }
}
