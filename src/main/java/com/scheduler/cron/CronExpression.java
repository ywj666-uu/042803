package com.scheduler.cron;

import java.io.Serializable;
import java.text.ParseException;
import java.util.*;

/**
 * Cron表达式解析器
 * 支持标准的Cron表达式格式：秒 分 时 日 月 周 [年]
 */
public class CronExpression implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * Cron表达式字段数量（不含年）
     */
    private static final int CRON_FIELDS = 6;

    /**
     * Cron表达式字段数量（含年）
     */
    private static final int CRON_FIELDS_WITH_YEAR = 7;

    /**
     * 秒字段的合法范围
     */
    private static final int[] SECOND_RANGE = {0, 59};

    /**
     * 分字段的合法范围
     */
    private static final int[] MINUTE_RANGE = {0, 59};

    /**
     * 小时字段的合法范围
     */
    private static final int[] HOUR_RANGE = {0, 23};

    /**
     * 日期字段的合法范围
     */
    private static final int[] DAY_OF_MONTH_RANGE = {1, 31};

    /**
     * 月份字段的合法范围
     */
    private static final int[] MONTH_RANGE = {1, 12};

    /**
     * 星期字段的合法范围
     */
    private static final int[] DAY_OF_WEEK_RANGE = {1, 7};

    /**
     * 年份字段的合法范围
     */
    private static final int[] YEAR_RANGE = {1970, 2199};

    /**
     * 原始Cron表达式
     */
    private final String cronExpression;

    /**
     * 解析后的秒字段
     */
    private final CronField seconds;

    /**
     * 解析后的分字段
     */
    private final CronField minutes;

    /**
     * 解析后的小时字段
     */
    private final CronField hours;

    /**
     * 解析后的日期字段
     */
    private final CronField dayOfMonth;

    /**
     * 解析后的月份字段
     */
    private final CronField month;

    /**
     * 解析后的星期字段
     */
    private final CronField dayOfWeek;

    /**
     * 解析后的年份字段
     */
    private final CronField year;

    /**
     * 月份名称映射
     */
    private static final Map<String, Integer> MONTH_NAMES = new HashMap<>();

    /**
     * 星期名称映射
     */
    private static final Map<String, Integer> DAY_NAMES = new HashMap<>();

    static {
        // 初始化月份名称映射
        MONTH_NAMES.put("JAN", 1);
        MONTH_NAMES.put("FEB", 2);
        MONTH_NAMES.put("MAR", 3);
        MONTH_NAMES.put("APR", 4);
        MONTH_NAMES.put("MAY", 5);
        MONTH_NAMES.put("JUN", 6);
        MONTH_NAMES.put("JUL", 7);
        MONTH_NAMES.put("AUG", 8);
        MONTH_NAMES.put("SEP", 9);
        MONTH_NAMES.put("OCT", 10);
        MONTH_NAMES.put("NOV", 11);
        MONTH_NAMES.put("DEC", 12);

        // 初始化星期名称映射
        DAY_NAMES.put("SUN", 1);
        DAY_NAMES.put("MON", 2);
        DAY_NAMES.put("TUE", 3);
        DAY_NAMES.put("WED", 4);
        DAY_NAMES.put("THU", 5);
        DAY_NAMES.put("FRI", 6);
        DAY_NAMES.put("SAT", 7);
    }

    /**
     * 构造函数
     *
     * @param cronExpression Cron表达式
     * @throws ParseException 如果表达式格式不正确
     */
    public CronExpression(String cronExpression) throws ParseException {
        if (cronExpression == null || cronExpression.isEmpty()) {
            throw new IllegalArgumentException("Cron expression cannot be null or empty");
        }

        this.cronExpression = cronExpression.trim();
        String[] fields = this.cronExpression.split("\\s+");

        if (fields.length != CRON_FIELDS && fields.length != CRON_FIELDS_WITH_YEAR) {
            throw new ParseException(
                "Cron expression must have 6 or 7 fields (second minute hour day month week [year]): " + cronExpression,
                0
            );
        }

        // 解析各个字段
        this.seconds = parseField(fields[0], SECOND_RANGE, "seconds");
        this.minutes = parseField(fields[1], MINUTE_RANGE, "minutes");
        this.hours = parseField(fields[2], HOUR_RANGE, "hours");
        this.dayOfMonth = parseField(fields[3], DAY_OF_MONTH_RANGE, "day of month");
        this.month = parseField(fields[4], MONTH_RANGE, "month");
        this.dayOfWeek = parseField(fields[5], DAY_OF_WEEK_RANGE, "day of week");

        if (fields.length == CRON_FIELDS_WITH_YEAR) {
            this.year = parseField(fields[6], YEAR_RANGE, "year");
        } else {
            this.year = CronField.allValues(YEAR_RANGE[0], YEAR_RANGE[1]);
        }

        // 验证日期和星期的组合
        validateDayOfMonthAndDayOfWeek();
    }

    /**
     * 解析Cron字段
     *
     * @param field      字段值
     * @param range      合法范围
     * @param fieldName  字段名称（用于错误消息）
     * @return 解析后的CronField
     * @throws ParseException 如果解析失败
     */
    private CronField parseField(String field, int[] range, String fieldName) throws ParseException {
        try {
            // 替换月份和星期的名称
            String processedField = field.toUpperCase();
            for (Map.Entry<String, Integer> entry : MONTH_NAMES.entrySet()) {
                processedField = processedField.replace(entry.getKey(), String.valueOf(entry.getValue()));
            }
            for (Map.Entry<String, Integer> entry : DAY_NAMES.entrySet()) {
                processedField = processedField.replace(entry.getKey(), String.valueOf(entry.getValue()));
            }

            return CronField.parse(processedField, range[0], range[1]);
        } catch (Exception e) {
            throw new ParseException(
                "Invalid " + fieldName + " field: " + field + " - " + e.getMessage(),
                0
            );
        }
    }

    /**
     * 验证日期和星期的组合
     *
     * @throws ParseException 如果组合无效
     */
    private void validateDayOfMonthAndDayOfWeek() throws ParseException {
        // 如果日期和星期都不是通配符，需要特殊处理
        // 标准Cron中，日期和星期是"或"的关系
        if (!dayOfMonth.isAll() && !dayOfWeek.isAll()) {
            // 这种情况是合法的，表示满足其中一个条件即可
            // 这里不做限制，在计算下一次执行时间时处理
        }
    }

    /**
     * 计算下一次执行时间
     *
     * @param afterTime 从哪个时间点开始计算
     * @return 下一次执行时间，如果没有则返回null
     */
    public Date getNextValidTimeAfter(Date afterTime) {
        if (afterTime == null) {
            afterTime = new Date();
        }

        Calendar calendar = Calendar.getInstance();
        calendar.setTime(afterTime);
        calendar.set(Calendar.MILLISECOND, 0);

        // 从下一秒开始搜索
        calendar.add(Calendar.SECOND, 1);

        // 最多搜索5年
        int maxYears = 5;
        int startYear = calendar.get(Calendar.YEAR);

        while (calendar.get(Calendar.YEAR) - startYear <= maxYears) {
            // 检查年份
            if (!year.contains(calendar.get(Calendar.YEAR))) {
                // 跳转到下一年
                calendar.set(Calendar.MONTH, Calendar.JANUARY);
                calendar.set(Calendar.DAY_OF_MONTH, 1);
                calendar.set(Calendar.HOUR_OF_DAY, 0);
                calendar.set(Calendar.MINUTE, 0);
                calendar.set(Calendar.SECOND, 0);
                calendar.add(Calendar.YEAR, 1);
                continue;
            }

            // 检查月份
            if (!month.contains(calendar.get(Calendar.MONTH) + 1)) {
                // 跳转到下一月
                calendar.set(Calendar.DAY_OF_MONTH, 1);
                calendar.set(Calendar.HOUR_OF_DAY, 0);
                calendar.set(Calendar.MINUTE, 0);
                calendar.set(Calendar.SECOND, 0);
                calendar.add(Calendar.MONTH, 1);
                continue;
            }

            // 检查日期（需要同时考虑日期和星期）
            int day = calendar.get(Calendar.DAY_OF_MONTH);
            int weekDay = calendar.get(Calendar.DAY_OF_WEEK);

            boolean dayValid = dayOfMonth.contains(day);
            boolean weekDayValid = dayOfWeek.contains(weekDay);

            // 处理日期和星期的"或"关系
            boolean dateValid;
            if (dayOfMonth.isAll() && dayOfWeek.isAll()) {
                dateValid = true;
            } else if (dayOfMonth.isAll()) {
                dateValid = weekDayValid;
            } else if (dayOfWeek.isAll()) {
                dateValid = dayValid;
            } else {
                // 都不是通配符，满足任一即可
                dateValid = dayValid || weekDayValid;
            }

            if (!dateValid) {
                // 跳转到下一天
                calendar.set(Calendar.HOUR_OF_DAY, 0);
                calendar.set(Calendar.MINUTE, 0);
                calendar.set(Calendar.SECOND, 0);
                calendar.add(Calendar.DAY_OF_MONTH, 1);
                continue;
            }

            // 检查小时
            if (!hours.contains(calendar.get(Calendar.HOUR_OF_DAY))) {
                // 跳转到下一小时
                calendar.set(Calendar.MINUTE, 0);
                calendar.set(Calendar.SECOND, 0);
                calendar.add(Calendar.HOUR_OF_DAY, 1);
                continue;
            }

            // 检查分钟
            if (!minutes.contains(calendar.get(Calendar.MINUTE))) {
                // 跳转到下一分钟
                calendar.set(Calendar.SECOND, 0);
                calendar.add(Calendar.MINUTE, 1);
                continue;
            }

            // 检查秒
            if (!seconds.contains(calendar.get(Calendar.SECOND))) {
                calendar.add(Calendar.SECOND, 1);
                continue;
            }

            // 找到匹配的时间
            return calendar.getTime();
        }

        // 没有找到下一次执行时间
        return null;
    }

    /**
     * 计算下一次执行时间（从当前时间开始）
     *
     * @return 下一次执行时间
     */
    public Date getNextValidTime() {
        return getNextValidTimeAfter(new Date());
    }

    /**
     * 获取原始Cron表达式
     *
     * @return Cron表达式
     */
    public String getCronExpression() {
        return cronExpression;
    }

    /**
     * 获取秒字段
     *
     * @return 秒字段
     */
    public CronField getSeconds() {
        return seconds;
    }

    /**
     * 获取分钟字段
     *
     * @return 分钟字段
     */
    public CronField getMinutes() {
        return minutes;
    }

    /**
     * 获取小时字段
     *
     * @return 小时字段
     */
    public CronField getHours() {
        return hours;
    }

    /**
     * 获取日期字段
     *
     * @return 日期字段
     */
    public CronField getDayOfMonth() {
        return dayOfMonth;
    }

    /**
     * 获取月份字段
     *
     * @return 月份字段
     */
    public CronField getMonth() {
        return month;
    }

    /**
     * 获取星期字段
     *
     * @return 星期字段
     */
    public CronField getDayOfWeek() {
        return dayOfWeek;
    }

    /**
     * 获取年份字段
     *
     * @return 年份字段
     */
    public CronField getYear() {
        return year;
    }

    /**
     * 验证Cron表达式是否合法
     *
     * @param cronExpression Cron表达式
     * @return 是否合法
     */
    public static boolean isValid(String cronExpression) {
        try {
            new CronExpression(cronExpression);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public String toString() {
        return cronExpression;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CronExpression that = (CronExpression) o;
        return cronExpression.equals(that.cronExpression);
    }

    @Override
    public int hashCode() {
        return cronExpression.hashCode();
    }
}
