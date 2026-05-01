package com.scheduler.metrics;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 指标基类
 * 
 * <p>所有指标的公共属性：</p>
 * <ul>
 *   <li>name：指标名称</li>
 *   <li>type：指标类型</li>
 *   <li>labels：标签（维度）</li>
 *   <li>help：帮助描述</li>
 * </ul>
 */
public abstract class Metric {
    
    /** 指标名称 */
    protected final String name;
    
    /** 指标类型 */
    protected final MetricType type;
    
    /** 帮助描述 */
    protected final String help;
    
    /** 标签（维度），线程安全 */
    protected final Map<String, String> labels = new ConcurrentHashMap<>();
    
    /** 创建时间戳 */
    protected final long createdAt;

    /**
     * 构造函数
     *
     * @param name  指标名称
     * @param type  指标类型
     * @param help  帮助描述
     */
    protected Metric(String name, MetricType type, String help) {
        this.name = name;
        this.type = type;
        this.help = help != null ? help : "";
        this.createdAt = System.currentTimeMillis();
    }

    /**
     * 获取指标名称
     */
    public String getName() {
        return name;
    }

    /**
     * 获取指标类型
     */
    public MetricType getType() {
        return type;
    }

    /**
     * 获取帮助描述
     */
    public String getHelp() {
        return help;
    }

    /**
     * 添加标签
     *
     * @param key   标签键
     * @param value 标签值
     */
    public void addLabel(String key, String value) {
        if (key != null && value != null) {
            labels.put(key, value);
        }
    }

    /**
     * 添加多个标签
     *
     * @param labels 标签Map
     */
    public void addLabels(Map<String, String> labels) {
        if (labels != null) {
            this.labels.putAll(labels);
        }
    }

    /**
     * 获取标签
     *
     * @param key 标签键
     * @return 标签值
     */
    public String getLabel(String key) {
        return labels.get(key);
    }

    /**
     * 获取所有标签
     */
    public Map<String, String> getLabels() {
        return new ConcurrentHashMap<>(labels);
    }

    /**
     * 移除标签
     */
    public void removeLabel(String key) {
        labels.remove(key);
    }

    /**
     * 清空标签
     */
    public void clearLabels() {
        labels.clear();
    }

    /**
     * 检查是否包含标签
     */
    public boolean hasLabel(String key) {
        return labels.containsKey(key);
    }

    /**
     * 获取创建时间
     */
    public long getCreatedAt() {
        return createdAt;
    }

    /**
     * 获取指标值（抽象方法）
     */
    public abstract Number getValue();

    /**
     * 重置指标
     */
    public abstract void reset();

    /**
     * 导出为Prometheus格式
     */
    public String toPrometheusFormat() {
        StringBuilder sb = new StringBuilder();
        
        // HELP行
        if (!help.isEmpty()) {
            sb.append("# HELP ").append(name).append(" ").append(help).append("\n");
        }
        
        // TYPE行
        sb.append("# TYPE ").append(name).append(" ").append(type.getValue()).append("\n");
        
        // 指标值
        sb.append(name);
        
        // 标签（如果有）
        if (!labels.isEmpty()) {
            sb.append("{");
            boolean first = true;
            for (Map.Entry<String, String> entry : labels.entrySet()) {
                if (!first) {
                    sb.append(",");
                }
                sb.append(entry.getKey()).append("=\"").append(entry.getValue()).append("\"");
                first = false;
            }
            sb.append("}");
        }
        
        sb.append(" ").append(formatValue(getValue())).append("\n");
        
        return sb.toString();
    }

    /**
     * 格式化数值
     */
    protected String formatValue(Number value) {
        if (value == null) {
            return "0";
        }
        if (value instanceof Double || value instanceof Float) {
            return String.format("%.6f", value.doubleValue());
        }
        return value.toString();
    }

    @Override
    public String toString() {
        return "Metric{" +
                "name='" + name + '\'' +
                ", type=" + type +
                ", labels=" + labels +
                ", value=" + getValue() +
                '}';
    }
}
