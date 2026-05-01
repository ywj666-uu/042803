package com.scheduler.metrics;

import java.util.concurrent.atomic.AtomicDouble;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;

/**
 * 仪表盘（Gauge）
 * 
 * <p>特性：</p>
 * <ul>
 *   <li>可增可减，反映瞬时状态</li>
 *   <li>适合统计：当前值、温度、内存使用、队列长度、活跃任务数等</li>
 *   <li>支持直接设置值，或使用Supplier延迟获取</li>
 * </ul>
 * 
 * <p>示例：</p>
 * <pre>
 * // 方式1：手动设置
 * Gauge runningTasks = Gauge.builder("scheduler_running_tasks")
 *     .help("Number of currently running tasks")
 *     .build();
 * runningTasks.set(5);
 * runningTasks.inc();
 * 
 * // 方式2：使用Supplier（延迟获取）
 * Gauge queueSize = Gauge.builder("scheduler_queue_size")
 *     .help("Queue size")
 *     .supplier(() -> queue.size())
 *     .build();
 * </pre>
 */
public class Gauge extends Metric {
    
    /** 原子长整型值 */
    private final AtomicLong longValue = new AtomicLong(0);
    
    /** 原子双精度浮点值 */
    private final AtomicDouble doubleValue = new AtomicDouble(0.0);
    
    /** 长整型供应者（延迟获取） */
    private LongSupplier longSupplier;
    
    /** 双精度浮点供应者（延迟获取） */
    private DoubleSupplier doubleSupplier;
    
    /** 是否使用浮点数 */
    private final boolean useDouble;
    
    /** 是否使用供应者模式 */
    private final boolean useSupplier;

    /**
     * 构造函数
     *
     * @param name  指标名称
     * @param help  帮助描述
     */
    public Gauge(String name, String help) {
        this(name, help, false);
    }

    /**
     * 构造函数
     *
     * @param name      指标名称
     * @param help      帮助描述
     * @param useDouble 是否使用浮点数
     */
    public Gauge(String name, String help, boolean useDouble) {
        super(name, MetricType.GAUGE, help);
        this.useDouble = useDouble;
        this.useSupplier = false;
    }

    /**
     * 构造函数（供应者模式）
     *
     * @param name          指标名称
     * @param help          帮助描述
     * @param longSupplier  长整型供应者
     */
    public Gauge(String name, String help, LongSupplier longSupplier) {
        super(name, MetricType.GAUGE, help);
        this.longSupplier = longSupplier;
        this.useDouble = false;
        this.useSupplier = true;
    }

    /**
     * 构造函数（供应者模式）
     *
     * @param name              指标名称
     * @param help              帮助描述
     * @param doubleSupplier    双精度浮点供应者
     */
    public Gauge(String name, String help, DoubleSupplier doubleSupplier) {
        super(name, MetricType.GAUGE, help);
        this.doubleSupplier = doubleSupplier;
        this.useDouble = true;
        this.useSupplier = true;
    }

    /**
     * 设置值
     */
    public void set(long value) {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode, cannot set value directly");
        }
        longValue.set(value);
    }

    /**
     * 设置浮点值
     */
    public void set(double value) {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode, cannot set value directly");
        }
        doubleValue.set(value);
    }

    /**
     * 加1
     */
    public void inc() {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode, cannot increment directly");
        }
        longValue.incrementAndGet();
    }

    /**
     * 加指定值
     */
    public void inc(long delta) {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode, cannot increment directly");
        }
        longValue.addAndGet(delta);
    }

    /**
     * 加指定浮点值
     */
    public void inc(double delta) {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode, cannot increment directly");
        }
        doubleValue.addAndGet(delta);
    }

    /**
     * 减1
     */
    public void dec() {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode, cannot decrement directly");
        }
        longValue.decrementAndGet();
    }

    /**
     * 减指定值
     */
    public void dec(long delta) {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode, cannot decrement directly");
        }
        longValue.addAndGet(-delta);
    }

    /**
     * 减指定浮点值
     */
    public void dec(double delta) {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode, cannot decrement directly");
        }
        doubleValue.addAndGet(-delta);
    }

    /**
     * 获取并加1
     */
    public long getAndIncrement() {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode");
        }
        return longValue.getAndIncrement();
    }

    /**
     * 获取并减1
     */
    public long getAndDecrement() {
        if (useSupplier) {
            throw new IllegalStateException("Gauge is in supplier mode");
        }
        return longValue.getAndDecrement();
    }

    /**
     * 获取值
     */
    @Override
    public Number getValue() {
        if (useSupplier) {
            if (useDouble && doubleSupplier != null) {
                return doubleSupplier.getAsDouble();
            } else if (longSupplier != null) {
                return longSupplier.getAsLong();
            }
            return 0;
        }
        
        if (useDouble) {
            return doubleValue.get();
        }
        return longValue.get();
    }

    /**
     * 获取整数值
     */
    public long getLongValue() {
        if (useSupplier) {
            if (longSupplier != null) {
                return longSupplier.getAsLong();
            }
            if (doubleSupplier != null) {
                return (long) doubleSupplier.getAsDouble();
            }
            return 0;
        }
        
        if (useDouble) {
            return (long) doubleValue.get();
        }
        return longValue.get();
    }

    /**
     * 获取浮点数值
     */
    public double getDoubleValue() {
        if (useSupplier) {
            if (doubleSupplier != null) {
                return doubleSupplier.getAsDouble();
            }
            if (longSupplier != null) {
                return (double) longSupplier.getAsLong();
            }
            return 0.0;
        }
        
        if (useDouble) {
            return doubleValue.get();
        }
        return (double) longValue.get();
    }

    /**
     * 重置
     */
    @Override
    public void reset() {
        if (useSupplier) {
            // 供应者模式下不做任何事
            return;
        }
        longValue.set(0);
        doubleValue.set(0.0);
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
        private LongSupplier longSupplier;
        private DoubleSupplier doubleSupplier;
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

        public Builder supplier(LongSupplier supplier) {
            this.longSupplier = supplier;
            return this;
        }

        public Builder supplier(DoubleSupplier supplier) {
            this.doubleSupplier = supplier;
            return this;
        }

        public Builder label(String key, String value) {
            this.labels.put(key, value);
            return this;
        }

        public Gauge build() {
            Gauge gauge;
            if (longSupplier != null) {
                gauge = new Gauge(name, help, longSupplier);
            } else if (doubleSupplier != null) {
                gauge = new Gauge(name, help, doubleSupplier);
            } else {
                gauge = new Gauge(name, help, useDouble);
            }
            gauge.addLabels(labels);
            return gauge;
        }
    }
}
