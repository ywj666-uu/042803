package com.scheduler.metrics;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * 直方图（Histogram）
 * 
 * <p>特性：</p>
 * <ul>
 *   <li>统计数据分布，包含桶（bucket）、总数（count）、总和（sum）</li>
 *   <li>适合统计：请求延迟、任务执行时间等</li>
 *   <li>支持自定义桶边界</li>
 * </ul>
 * 
 * <p>Prometheus格式示例：</p>
 * <pre>
 * scheduler_task_duration_seconds_bucket{le="0.1"} 5
 * scheduler_task_duration_seconds_bucket{le="0.5"} 15
 * scheduler_task_duration_seconds_bucket{le="1.0"} 18
 * scheduler_task_duration_seconds_bucket{le="+Inf"} 20
 * scheduler_task_duration_seconds_count 20
 * scheduler_task_duration_seconds_sum 15.5
 * </pre>
 */
public class Histogram extends Metric {
    
    /** 桶边界 */
    private final double[] buckets;
    
    /** 桶计数器 */
    private final LongAdder[] bucketCounts;
    
    /** 观测总数 */
    private final LongAdder count = new LongAdder();
    
    /** 观测总和 */
    private final LongAdder sum = new LongAdder();
    
    /** 最小值 */
    private final AtomicLong min = new AtomicLong(Long.MAX_VALUE);
    
    /** 最大值 */
    private final AtomicLong max = new AtomicLong(Long.MIN_VALUE);

    /**
     * 默认桶（毫秒级延迟统计）
     */
    public static final double[] DEFAULT_BUCKETS = {
        1.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0,
        1000.0, 2500.0, 5000.0, 7500.0, 10000.0
    };

    /**
     * 构造函数
     *
     * @param name  指标名称
     * @param help  帮助描述
     */
    public Histogram(String name, String help) {
        this(name, help, DEFAULT_BUCKETS);
    }

    /**
     * 构造函数
     *
     * @param name    指标名称
     * @param help    帮助描述
     * @param buckets 桶边界数组
     */
    public Histogram(String name, String help, double[] buckets) {
        super(name, MetricType.HISTOGRAM, help);
        
        if (buckets == null || buckets.length == 0) {
            throw new IllegalArgumentException("Buckets cannot be null or empty");
        }
        
        // 复制并排序桶
        this.buckets = Arrays.copyOf(buckets, buckets.length);
        Arrays.sort(this.buckets);
        
        // 初始化桶计数器（比桶数多1，最后一个是+Inf）
        this.bucketCounts = new LongAdder[this.buckets.length + 1];
        for (int i = 0; i < bucketCounts.length; i++) {
            bucketCounts[i] = new LongAdder();
        }
    }

    /**
     * 记录一个观测值
     *
     * @param value 观测值
     */
    public void observe(long value) {
        observe((double) value);
    }

    /**
     * 记录一个观测值
     *
     * @param value 观测值
     */
    public void observe(double value) {
        // 更新总和
        sum.add((long) value);
        
        // 更新总数
        count.increment();
        
        // 更新最小值
        updateMin((long) value);
        
        // 更新最大值
        updateMax((long) value);
        
        // 更新桶计数器
        updateBuckets(value);
    }

    /**
     * 更新桶计数器
     */
    private void updateBuckets(double value) {
        // 找到第一个 >= value 的桶
        int bucketIndex = Arrays.binarySearch(buckets, value);
        
        if (bucketIndex < 0) {
            // 没有找到，计算插入点
            bucketIndex = -bucketIndex - 1;
        } else {
            // 找到了，但可能有多个相同值，需要找到最后一个
            while (bucketIndex < buckets.length - 1 && buckets[bucketIndex + 1] == value) {
                bucketIndex++;
            }
        }
        
        // 所有包含该值的桶都要加1
        // 在Prometheus中，每个桶是累计的
        // 比如 le="0.5" 包含所有 <= 0.5 的值
        // 所以 value <= buckets[i] 的所有桶 i 都要加1
        
        for (int i = bucketIndex; i < bucketCounts.length - 1; i++) {
            bucketCounts[i].increment();
        }
        // +Inf 桶总是加1
        bucketCounts[bucketCounts.length - 1].increment();
    }

    /**
     * 更新最小值
     */
    private void updateMin(long value) {
        long currentMin = min.get();
        while (value < currentMin) {
            if (min.compareAndSet(currentMin, value)) {
                break;
            }
            currentMin = min.get();
        }
    }

    /**
     * 更新最大值
     */
    private void updateMax(long value) {
        long currentMax = max.get();
        while (value > currentMax) {
            if (max.compareAndSet(currentMax, value)) {
                break;
            }
            currentMax = max.get();
        }
    }

    /**
     * 开始计时
     *
     * @return 计时器上下文，用于结束计时
     */
    public TimerContext startTimer() {
        return new TimerContext(this);
    }

    /**
     * 获取观测总数
     */
    public long getCount() {
        return count.sum();
    }

    /**
     * 获取观测总和
     */
    public long getSum() {
        return sum.sum();
    }

    /**
     * 获取平均值
     */
    public double getAverage() {
        long c = count.sum();
        if (c == 0) {
            return 0.0;
        }
        return (double) sum.sum() / c;
    }

    /**
     * 获取最小值
     */
    public long getMin() {
        long m = min.get();
        return m == Long.MAX_VALUE ? 0 : m;
    }

    /**
     * 获取最大值
     */
    public long getMax() {
        long m = max.get();
        return m == Long.MIN_VALUE ? 0 : m;
    }

    /**
     * 获取桶边界
     */
    public double[] getBuckets() {
        return Arrays.copyOf(buckets, buckets.length);
    }

    /**
     * 获取桶计数
     */
    public long[] getBucketCounts() {
        long[] counts = new long[bucketCounts.length];
        for (int i = 0; i < bucketCounts.length; i++) {
            counts[i] = bucketCounts[i].sum();
        }
        return counts;
    }

    /**
     * 获取值（返回平均值）
     */
    @Override
    public Number getValue() {
        return getAverage();
    }

    /**
     * 重置
     */
    @Override
    public void reset() {
        count.reset();
        sum.reset();
        min.set(Long.MAX_VALUE);
        max.set(Long.MIN_VALUE);
        for (LongAdder bucketCount : bucketCounts) {
            bucketCount.reset();
        }
    }

    /**
     * 导出为Prometheus格式
     */
    @Override
    public String toPrometheusFormat() {
        StringBuilder sb = new StringBuilder();
        
        if (!help.isEmpty()) {
            sb.append("# HELP ").append(name).append(" ").append(help).append("\n");
        }
        sb.append("# TYPE ").append(name).append(" ").append(type.getValue()).append("\n");
        
        long[] counts = getBucketCounts();
        
        // 输出每个桶
        for (int i = 0; i < buckets.length; i++) {
            sb.append(name).append("_bucket{le=\"");
            sb.append(formatValue(buckets[i])).append("\"} ");
            sb.append(counts[i]).append("\n");
        }
        
        // 输出 +Inf 桶
        sb.append(name).append("_bucket{le=\"+Inf\"} ");
        sb.append(counts[counts.length - 1]).append("\n");
        
        // 输出 count 和 sum
        sb.append(name).append("_count ").append(getCount()).append("\n");
        sb.append(name).append("_sum ").append(getSum()).append("\n");
        
        return sb.toString();
    }

    /**
     * 创建构建器
     */
    public static Builder builder(String name) {
        return new Builder(name);
    }

    /**
     * 计时器上下文
     * 用于记录开始时间，结束时自动记录到Histogram
     */
    public static class TimerContext implements AutoCloseable {
        private final Histogram histogram;
        private final long startTime;

        public TimerContext(Histogram histogram) {
            this.histogram = histogram;
            this.startTime = System.nanoTime();
        }

        /**
         * 结束计时并记录
         *
         * @return 经过的时间（纳秒）
         */
        public long stop() {
            long elapsed = System.nanoTime() - startTime;
            histogram.observe(elapsed);
            return elapsed;
        }

        /**
         * 结束计时并记录（毫秒）
         *
         * @return 经过的时间（毫秒）
         */
        public long stopMillis() {
            return stop() / 1_000_000;
        }

        /**
         * try-with-resources 自动调用
         */
        @Override
        public void close() {
            stop();
        }
    }

    /**
     * 构建器
     */
    public static class Builder {
        private final String name;
        private String help = "";
        private double[] buckets = DEFAULT_BUCKETS;
        private final java.util.Map<String, String> labels = new java.util.HashMap<>();

        public Builder(String name) {
            this.name = name;
        }

        public Builder help(String help) {
            this.help = help;
            return this;
        }

        public Builder buckets(double... buckets) {
            this.buckets = buckets;
            return this;
        }

        public Builder buckets(long... buckets) {
            this.buckets = new double[buckets.length];
            for (int i = 0; i < buckets.length; i++) {
                this.buckets[i] = buckets[i];
            }
            return this;
        }

        public Builder label(String key, String value) {
            this.labels.put(key, value);
            return this;
        }

        public Histogram build() {
            Histogram histogram = new Histogram(name, help, buckets);
            histogram.addLabels(labels);
            return histogram;
        }
    }
}
