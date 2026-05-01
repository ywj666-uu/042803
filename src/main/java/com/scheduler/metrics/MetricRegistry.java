package com.scheduler.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * 指标注册表
 * 
 * <p>管理所有指标的注册、查询、导出</p>
 * 
 * <p>功能：</p>
 * <ul>
 *   <li>注册和注销指标</li>
 *   <li>按名称、类型、标签查询指标</li>
 *   <li>导出所有指标为Prometheus格式</li>
 *   <li>支持多个注册表实例（多租户）</li>
 * </ul>
 */
public class MetricRegistry {
    private static final Logger logger = LoggerFactory.getLogger(MetricRegistry.class);

    /** 全局默认注册表 */
    private static final MetricRegistry GLOBAL_REGISTRY = new MetricRegistry("global");

    /** 注册表名称 */
    private final String name;

    /** 所有指标的映射 */
    private final ConcurrentHashMap<String, Metric> metrics = new ConcurrentHashMap<>();

    /** 读写锁，保证线程安全 */
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    /** 创建时间 */
    private final long createdAt;

    /**
     * 获取全局注册表
     */
    public static MetricRegistry global() {
        return GLOBAL_REGISTRY;
    }

    /**
     * 构造函数
     *
     * @param name 注册表名称
     */
    public MetricRegistry(String name) {
        this.name = name;
        this.createdAt = System.currentTimeMillis();
        logger.info("MetricRegistry '{}' created", name);
    }

    /**
     * 获取注册表名称
     */
    public String getName() {
        return name;
    }

    /**
     * 获取创建时间
     */
    public long getCreatedAt() {
        return createdAt;
    }

    // ==================== 注册/注销 ====================

    /**
     * 注册指标
     *
     * @param metric 指标
     * @return 已注册的指标（如果已存在则返回旧的）
     */
    public <M extends Metric> M register(M metric) {
        return register(metric.getName(), metric);
    }

    /**
     * 注册指标（指定名称）
     *
     * @param name   指标名称
     * @param metric 指标
     * @return 已注册的指标
     */
    @SuppressWarnings("unchecked")
    public <M extends Metric> M register(String name, M metric) {
        if (name == null || name.isEmpty()) {
            throw new IllegalArgumentException("Metric name cannot be null or empty");
        }
        if (metric == null) {
            throw new IllegalArgumentException("Metric cannot be null");
        }

        lock.writeLock().lock();
        try {
            Metric existing = metrics.putIfAbsent(name, metric);
            if (existing != null) {
                logger.warn("Metric '{}' already exists, returning existing", name);
                return (M) existing;
            }
            logger.debug("Metric '{}' registered (type: {})", name, metric.getType());
            return metric;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 注销指标
     *
     * @param name 指标名称
     * @return 是否成功注销
     */
    public boolean remove(String name) {
        if (name == null) {
            return false;
        }

        lock.writeLock().lock();
        try {
            Metric removed = metrics.remove(name);
            if (removed != null) {
                logger.debug("Metric '{}' removed", name);
                return true;
            }
            return false;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 注销所有指标
     */
    public void clear() {
        lock.writeLock().lock();
        try {
            int count = metrics.size();
            metrics.clear();
            logger.info("MetricRegistry '{}' cleared, removed {} metrics", name, count);
        } finally {
            lock.writeLock().unlock();
        }
    }

    // ==================== 查询 ====================

    /**
     * 获取指标
     *
     * @param name 指标名称
     * @return 指标（如果不存在则返回null）
     */
    public Metric get(String name) {
        return metrics.get(name);
    }

    /**
     * 获取指标（带类型转换）
     *
     * @param name  指标名称
     * @param clazz 指标类型
     * @return 指标（如果不存在或类型不匹配则返回null）
     */
    @SuppressWarnings("unchecked")
    public <M extends Metric> M get(String name, Class<M> clazz) {
        Metric metric = metrics.get(name);
        if (metric != null && clazz.isInstance(metric)) {
            return (M) metric;
        }
        return null;
    }

    /**
     * 检查是否包含指标
     */
    public boolean contains(String name) {
        return metrics.containsKey(name);
    }

    /**
     * 获取所有指标名称
     */
    public List<String> getNames() {
        return new ArrayList<>(metrics.keySet());
    }

    /**
     * 获取所有指标
     */
    public List<Metric> getAll() {
        return new ArrayList<>(metrics.values());
    }

    /**
     * 按类型获取指标
     *
     * @param type 指标类型
     * @return 该类型的所有指标
     */
    @SuppressWarnings("unchecked")
    public <M extends Metric> List<M> getByType(MetricType type) {
        List<M> result = new ArrayList<>();
        for (Map.Entry<String, Metric> entry : metrics.entrySet()) {
            if (entry.getValue().getType() == type) {
                result.add((M) entry.getValue());
            }
        }
        return result;
    }

    /**
     * 获取Counter
     */
    public Counter getCounter(String name) {
        return get(name, Counter.class);
    }

    /**
     * 获取Gauge
     */
    public Gauge getGauge(String name) {
        return get(name, Gauge.class);
    }

    /**
     * 获取Histogram
     */
    public Histogram getHistogram(String name) {
        return get(name, Histogram.class);
    }

    // ==================== 便捷方法：创建并注册 ====================

    /**
     * 创建并注册Counter
     */
    public Counter counter(String name) {
        return counter(name, "");
    }

    /**
     * 创建并注册Counter
     */
    public Counter counter(String name, String help) {
        Counter existing = getCounter(name);
        if (existing != null) {
            return existing;
        }
        return register(name, Counter.builder(name).help(help).build());
    }

    /**
     * 创建并注册Gauge
     */
    public Gauge gauge(String name) {
        return gauge(name, "");
    }

    /**
     * 创建并注册Gauge
     */
    public Gauge gauge(String name, String help) {
        Gauge existing = getGauge(name);
        if (existing != null) {
            return existing;
        }
        return register(name, Gauge.builder(name).help(help).build());
    }

    /**
     * 创建并注册Histogram
     */
    public Histogram histogram(String name) {
        return histogram(name, "");
    }

    /**
     * 创建并注册Histogram
     */
    public Histogram histogram(String name, String help) {
        Histogram existing = getHistogram(name);
        if (existing != null) {
            return existing;
        }
        return register(name, Histogram.builder(name).help(help).build());
    }

    /**
     * 创建并注册Histogram（带自定义桶）
     */
    public Histogram histogram(String name, String help, double... buckets) {
        Histogram existing = getHistogram(name);
        if (existing != null) {
            return existing;
        }
        return register(name, Histogram.builder(name).help(help).buckets(buckets).build());
    }

    // ==================== 导出 ====================

    /**
     * 导出为Prometheus格式
     *
     * @return Prometheus格式的字符串
     */
    public String toPrometheusFormat() {
        StringBuilder sb = new StringBuilder();
        
        lock.readLock().lock();
        try {
            for (Metric metric : metrics.values()) {
                sb.append(metric.toPrometheusFormat());
            }
        } finally {
            lock.readLock().unlock();
        }
        
        return sb.toString();
    }

    /**
     * 获取指标数量
     */
    public int size() {
        return metrics.size();
    }

    /**
     * 获取统计信息
     */
    public RegistryStats getStats() {
        int counterCount = 0;
        int gaugeCount = 0;
        int histogramCount = 0;

        for (Metric metric : metrics.values()) {
            switch (metric.getType()) {
                case COUNTER:
                    counterCount++;
                    break;
                case GAUGE:
                    gaugeCount++;
                    break;
                case HISTOGRAM:
                case TIMER:
                    histogramCount++;
                    break;
                default:
                    break;
            }
        }

        return new RegistryStats(name, size(), counterCount, gaugeCount, histogramCount);
    }

    /**
     * 注册表统计信息
     */
    public static class RegistryStats {
        private final String name;
        private final int totalMetrics;
        private final int counterCount;
        private final int gaugeCount;
        private final int histogramCount;

        public RegistryStats(String name, int totalMetrics,
                             int counterCount, int gaugeCount, int histogramCount) {
            this.name = name;
            this.totalMetrics = totalMetrics;
            this.counterCount = counterCount;
            this.gaugeCount = gaugeCount;
            this.histogramCount = histogramCount;
        }

        public String getName() { return name; }
        public int getTotalMetrics() { return totalMetrics; }
        public int getCounterCount() { return counterCount; }
        public int getGaugeCount() { return gaugeCount; }
        public int getHistogramCount() { return histogramCount; }

        @Override
        public String toString() {
            return "RegistryStats{" +
                    "name='" + name + '\'' +
                    ", totalMetrics=" + totalMetrics +
                    ", counterCount=" + counterCount +
                    ", gaugeCount=" + gaugeCount +
                    ", histogramCount=" + histogramCount +
                    '}';
        }
    }

    @Override
    public String toString() {
        return "MetricRegistry{" +
                "name='" + name + '\'' +
                ", metricCount=" + metrics.size() +
                '}';
    }
}
