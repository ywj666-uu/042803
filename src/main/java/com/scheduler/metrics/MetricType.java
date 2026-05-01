package com.scheduler.metrics;

/**
 * 指标类型枚举
 * 
 * <p>参考Prometheus指标模型定义：</p>
 * <ul>
 *   <li>Counter：只增不减的计数器</li>
 *   <li>Gauge：可增可减的仪表盘</li>
 *   <li>Histogram：直方图，统计分布</li>
 *   <li>Summary：摘要，统计分位数</li>
 *   <li>Timer：计时器，Histogram的特殊形式</li>
 * </ul>
 */
public enum MetricType {
    
    /**
     * 计数器（Counter）
     * 
     * <p>特性：</p>
     * <ul>
     *   <li>只增不减（除了重置）</li>
     *   <li>适合统计：请求总数、错误总数、任务提交数等</li>
     *   <li>通常配合 rate() 函数使用</li>
     * </ul>
     */
    COUNTER("counter"),
    
    /**
     * 仪表盘（Gauge）
     * 
     * <p>特性：</p>
     * <ul>
     *   <li>可增可减</li>
     *   <li>适合统计：当前值、温度、内存使用、队列长度等</li>
     *   <li>反映瞬时状态</li>
     * </ul>
     */
    GAUGE("gauge"),
    
    /**
     * 直方图（Histogram）
     * 
     * <p>特性：</p>
     * <ul>
     *   <li>统计数据分布</li>
     *   <li>包含：count（总数）、sum（总和）、bucket（桶）</li>
     *   <li>适合统计：请求延迟、任务执行时间等</li>
     *   <li>配合 histogram_quantile() 计算分位数</li>
     * </ul>
     */
    HISTOGRAM("histogram"),
    
    /**
     * 摘要（Summary）
     * 
     * <p>特性：</p>
     * <ul>
     *   <li>客户端计算分位数</li>
     *   <li>包含：count、sum、quantile（分位数）</li>
     *   <li>适合精确的分位数统计</li>
     *   <li>但不支持聚合</li>
     * </ul>
     */
    SUMMARY("summary"),
    
    /**
     * 计时器（Timer）
     * 
     * <p>特性：</p>
     * <ul>
     *   <li>Histogram的特殊形式</li>
     *   <li>专门用于时间统计</li>
     *   <li>自动记录开始和结束时间</li>
     * </ul>
     */
    TIMER("timer");

    private final String value;

    MetricType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    public static MetricType fromValue(String value) {
        for (MetricType type : values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        return GAUGE;
    }

    @Override
    public String toString() {
        return value;
    }
}
