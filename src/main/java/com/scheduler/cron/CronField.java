package com.scheduler.cron;

import java.io.Serializable;
import java.util.*;

/**
 * Cron字段
 * 表示Cron表达式中的单个字段
 */
public class CronField implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 字段的最小值
     */
    private final int min;

    /**
     * 字段的最大值
     */
    private final int max;

    /**
     * 字段的所有合法值集合
     */
    private final Set<Integer> values;

    /**
     * 原始字段表达式
     */
    private final String expression;

    /**
     * 是否表示所有值（通配符）
     */
    private final boolean all;

    /**
     * 构造函数
     *
     * @param expression 原始表达式
     * @param min        最小值
     * @param max        最大值
     * @param values     合法值集合
     */
    private CronField(String expression, int min, int max, Set<Integer> values) {
        this.expression = expression;
        this.min = min;
        this.max = max;
        this.values = new TreeSet<>(values);
        
        // 检查是否表示所有值
        boolean isAll = values.size() == (max - min + 1);
        for (int i = min; i <= max; i++) {
            if (!values.contains(i)) {
                isAll = false;
                break;
            }
        }
        this.all = isAll;
    }

    /**
     * 解析Cron字段表达式
     *
     * @param expression 字段表达式
     * @param min        最小值
     * @param max        最大值
     * @return CronField对象
     * @throws IllegalArgumentException 如果表达式无效
     */
    public static CronField parse(String expression, int min, int max) {
        if (expression == null || expression.isEmpty()) {
            throw new IllegalArgumentException("Expression cannot be null or empty");
        }

        Set<Integer> values = new HashSet<>();
        String[] parts = expression.split(",");

        for (String part : parts) {
            part = part.trim();
            if (part.isEmpty()) {
                continue;
            }

            parsePart(part, min, max, values);
        }

        return new CronField(expression, min, max, values);
    }

    /**
     * 解析单个表达式部分
     *
     * @param part   表达式部分
     * @param min    最小值
     * @param max    最大值
     * @param values 结果集合
     */
    private static void parsePart(String part, int min, int max, Set<Integer> values) {
        // 处理通配符
        if (part.equals("*")) {
            for (int i = min; i <= max; i++) {
                values.add(i);
            }
            return;
        }

        // 处理步进表达式（如 */5 或 1-10/2）
        int step = 1;
        int slashIndex = part.indexOf('/');
        if (slashIndex > 0) {
            String stepStr = part.substring(slashIndex + 1);
            try {
                step = Integer.parseInt(stepStr);
                if (step <= 0) {
                    throw new IllegalArgumentException("Step must be positive: " + stepStr);
                }
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid step: " + stepStr, e);
            }
            part = part.substring(0, slashIndex);
        }

        // 处理范围表达式（如 1-10 或 *）
        int dashIndex = part.indexOf('-');
        if (dashIndex > 0) {
            String startStr = part.substring(0, dashIndex);
            String endStr = part.substring(dashIndex + 1);
            try {
                int start = parseValue(startStr, min, max);
                int end = parseValue(endStr, min, max);
                if (start > end) {
                    throw new IllegalArgumentException("Invalid range: " + part);
                }
                for (int i = start; i <= end; i += step) {
                    values.add(i);
                }
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid range value: " + part, e);
            }
        } else if (part.equals("*")) {
            // 通配符 + 步进
            for (int i = min; i <= max; i += step) {
                values.add(i);
            }
        } else {
            // 单个值
            try {
                int value = parseValue(part, min, max);
                if (step > 1) {
                    // 单个值 + 步进（从该值开始，按步进递增）
                    for (int i = value; i <= max; i += step) {
                        values.add(i);
                    }
                } else {
                    values.add(value);
                }
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid value: " + part, e);
            }
        }
    }

    /**
     * 解析值（支持字符串和数字）
     *
     * @param valueStr 值字符串
     * @param min      最小值
     * @param max      最大值
     * @return 解析后的值
     */
    private static int parseValue(String valueStr, int min, int max) {
        int value = Integer.parseInt(valueStr);
        if (value < min || value > max) {
            throw new IllegalArgumentException(
                "Value " + value + " is out of range [" + min + ", " + max + "]"
            );
        }
        return value;
    }

    /**
     * 创建包含所有值的CronField
     *
     * @param min 最小值
     * @param max 最大值
     * @return CronField对象
     */
    public static CronField allValues(int min, int max) {
        Set<Integer> values = new HashSet<>();
        for (int i = min; i <= max; i++) {
            values.add(i);
        }
        return new CronField("*", min, max, values);
    }

    /**
     * 检查字段是否包含指定值
     *
     * @param value 要检查的值
     * @return 是否包含
     */
    public boolean contains(int value) {
        return values.contains(value);
    }

    /**
     * 获取下一个合法值
     *
     * @param current 当前值
     * @return 下一个合法值，如果没有则返回-1
     */
    public int nextValue(int current) {
        for (int value : values) {
            if (value > current) {
                return value;
            }
        }
        return -1;
    }

    /**
     * 获取最小值
     *
     * @return 最小值
     */
    public int getMin() {
        return min;
    }

    /**
     * 获取最大值
     *
     * @return 最大值
     */
    public int getMax() {
        return max;
    }

    /**
     * 获取所有合法值
     *
     * @return 合法值集合（只读）
     */
    public Set<Integer> getValues() {
        return Collections.unmodifiableSet(values);
    }

    /**
     * 获取原始表达式
     *
     * @return 原始表达式
     */
    public String getExpression() {
        return expression;
    }

    /**
     * 检查是否表示所有值
     *
     * @return 是否为通配符
     */
    public boolean isAll() {
        return all;
    }

    /**
     * 获取字段值的数量
     *
     * @return 值的数量
     */
    public int size() {
        return values.size();
    }

    @Override
    public String toString() {
        return "CronField{" +
                "expression='" + expression + '\'' +
                ", min=" + min +
                ", max=" + max +
                ", values=" + values +
                '}';
    }
}
