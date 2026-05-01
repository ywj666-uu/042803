package com.scheduler.metrics;

import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;

/**
 * 计数器（Counter）
 * 
 * <p>特性：</p>
 * <ul>
 *   <li>只增不减（除了重置）</li>
 *   <li>适合统计：请求总数、错误总数、任务提交数等</li>
 *   <li>高并发场景下使用 LongAdder/DoubleAdder 提高性能</li>
 * </ul>
 * 
 * <p>示例：</p>
 * <pre>
 * Counter tasksSubmitted = Counter.builder("scheduler_tasks_submitted_total")
 *     .help("Total number of tasks submitted")
 *     .label("group", "default")
 *     .build();
 * 
 * tasksSubmitted.inc();  // 加1
 * tasksSubmitted.inc(5); // 加5
 * </pre>
 */
public class Counter extends Metric {
    
    /** 整数计数器 */
    private final LongAdder longValue = new LongAdder();
    
    /** 浮点数计数器 */
    private final DoubleAdder doubleValue = new DoubleAdder();
    
    /** 是否使用浮点数 */
    private final boolean useDouble;

    /**
     * 构造函数
     *
     * @param name  指标名称
     * @param help  帮助描述
     */
    public Counter(String name, String help) {
        this(name, help, false);
    }

    /**
     * 构造函数
     *
     * @param name      指标名称
     * @param help      帮助描述
     * @param useDouble 是否使用浮点数
     */
    public Counter(String name, String help, boolean useDouble) {
        super(name, MetricType.COUNTER, help);
        this.useDouble = useDouble;
    }

    /**
     * 加1
     */
    public void inc() {
        if (useDouble) {
            doubleValue.add(1.0);
        } else {
            longValue.increment();
        }
    }

    /**
     * 加指定值
     *
     * @param delta 增量值（必须 >= 0）
     */
    public void inc(long delta) {
        if (delta < 0) {
            throw new IllegalArgumentException("Counter delta must be non-negative: " + delta);
        }
        if (useDouble) {
            doubleValue.add((double) delta);
        } else {
            longValue.add(delta);
        }
    }

    /**
     * 加指定浮点数值
     *
     * @param delta 增量值（必须 >= 0）
     */
    public void inc(double delta) {
        if (delta < 0) {
            throw new IllegalArgumentException("Counter delta must be non-negative: " + delta);
        }
        doubleValue.add(delta);
    }

    /**
     * 获取当前值
     */
    @Override
    public Number getValue() {
        if (useDouble) {
            return doubleValue.sum();
        }
        return longValue.sum();
    }

    /**
     * 获取整数值
     */
    public long getLongValue() {
        if (useDouble) {
            return doubleValue.sum().longValue();
        }
        return longValue.sum();
    }

    /**
     * 获取浮点数值
     */
    public double getDoubleValue() {
        if (useDouble) {
            return doubleValue.sum();
        }
        return longValue.sum();
    }

    /**
     * 重置计数器
     */
    @Override
    public void reset() {
        longValue.reset();
        doubleValue.reset();
    }

    /**
     * 获取并重置
     *
     * @return 重置前的值
     */
    public Number getAndReset() {
        if (useDouble) {
            return doubleValue.sumThenReset();
        }
        return longValue.sumThenReset();
    }

    /**
     * 创建构建器
     */
    public static Builder builder(String name) {
        return new Builder(name);
    }

    /**
     * 构建器
     */
    public static class Builder {
        private final String name;
        private String help = "";
        private boolean useDouble = false;
        private final java.util.Map<String, String> labels = new java.util.HashMap<>();

        public Builder(String name) {
            this.name = name;
        }

        public Builder help(String help) {
            this.help = help;
            return this;
        }

        public Builder useDouble() {
            this.useDouble = true;
            return this;
        }

        public Builder label(String key, String value) {
            this.labels.put(key, value);
            return this;
        }

        public Counter build() {
            Counter counter = new Counter(name, help, useDouble);
            counter.addLabels(labels);
            return counter;
        }
    }
}
