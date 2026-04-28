package com.scheduler.monitor;

import com.scheduler.core.TaskResult;
import com.scheduler.core.TaskStatus;

import java.io.Serializable;
import java.util.Date;

/**
 * 任务执行历史记录
 * 记录任务每次执行的详细信息
 */
public class TaskExecutionHistory implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * 执行记录ID
     */
    private final String executionId;

    /**
     * 任务ID
     */
    private final String taskId;

    /**
     * 任务名称
     */
    private final String taskName;

    /**
     * 执行状态
     */
    private final TaskStatus status;

    /**
     * 开始执行时间
     */
    private final Date startTime;

    /**
     * 结束执行时间
     */
    private final Date endTime;

    /**
     * 执行耗时（毫秒）
     */
    private final long executionTime;

    /**
     * 重试次数
     */
    private final int retryCount;

    /**
     * 执行结果数据
     */
    private final Object result;

    /**
     * 异常信息
     */
    private final String exceptionMessage;

    /**
     * 异常堆栈
     */
    private final String exceptionStackTrace;

    /**
     * 构造函数
     *
     * @param taskId     任务ID
     * @param taskName   任务名称
     * @param result     任务执行结果
     */
    public TaskExecutionHistory(String taskId, String taskName, TaskResult<?> result) {
        this.executionId = generateExecutionId(taskId);
        this.taskId = taskId;
        this.taskName = taskName;
        this.status = result.getStatus();
        this.startTime = new Date(result.getStartTime());
        this.endTime = new Date(result.getEndTime());
        this.executionTime = result.getExecutionTime();
        this.retryCount = result.getRetryCount();
        this.result = result.getResult();
        
        if (result.getException() != null) {
            this.exceptionMessage = result.getException().getMessage();
            this.exceptionStackTrace = getStackTrace(result.getException());
        } else {
            this.exceptionMessage = null;
            this.exceptionStackTrace = null;
        }
    }

    /**
     * 构造函数
     *
     * @param taskId          任务ID
     * @param taskName        任务名称
     * @param status          执行状态
     * @param startTime       开始时间
     * @param endTime         结束时间
     * @param retryCount      重试次数
     * @param result          执行结果
     * @param exceptionMessage 异常消息
     */
    public TaskExecutionHistory(String taskId, String taskName, TaskStatus status,
                                 long startTime, long endTime, int retryCount,
                                 Object result, String exceptionMessage) {
        this.executionId = generateExecutionId(taskId);
        this.taskId = taskId;
        this.taskName = taskName;
        this.status = status;
        this.startTime = new Date(startTime);
        this.endTime = new Date(endTime);
        this.executionTime = endTime > startTime ? endTime - startTime : 0;
        this.retryCount = retryCount;
        this.result = result;
        this.exceptionMessage = exceptionMessage;
        this.exceptionStackTrace = null;
    }

    /**
     * 生成执行记录ID
     *
     * @param taskId 任务ID
     * @return 执行记录ID
     */
    private static String generateExecutionId(String taskId) {
        return taskId + "-" + System.currentTimeMillis() + "-" + 
               (int)(Math.random() * 10000);
    }

    /**
     * 获取异常堆栈信息
     *
     * @param throwable 异常对象
     * @return 堆栈信息字符串
     */
    private static String getStackTrace(Throwable throwable) {
        StringBuilder sb = new StringBuilder();
        for (StackTraceElement element : throwable.getStackTrace()) {
            sb.append(element.toString()).append("\n");
        }
        return sb.toString();
    }

    /**
     * 检查执行是否成功
     *
     * @return 是否成功
     */
    public boolean isSuccess() {
        return status == TaskStatus.SUCCESS;
    }

    /**
     * 检查执行是否失败
     *
     * @return 是否失败
     */
    public boolean isFailed() {
        return status == TaskStatus.FAILED || status == TaskStatus.TIMEOUT;
    }

    public String getExecutionId() {
        return executionId;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getTaskName() {
        return taskName;
    }

    public TaskStatus getStatus() {
        return status;
    }

    public Date getStartTime() {
        return startTime;
    }

    public Date getEndTime() {
        return endTime;
    }

    public long getExecutionTime() {
        return executionTime;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public Object getResult() {
        return result;
    }

    public String getExceptionMessage() {
        return exceptionMessage;
    }

    public String getExceptionStackTrace() {
        return exceptionStackTrace;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("TaskExecutionHistory{")
                .append("executionId='").append(executionId).append('\'')
                .append(", taskId='").append(taskId).append('\'')
                .append(", taskName='").append(taskName).append('\'')
                .append(", status=").append(status)
                .append(", executionTime=").append(executionTime).append("ms")
                .append(", retryCount=").append(retryCount);
        
        if (exceptionMessage != null) {
            sb.append(", exception=").append(exceptionMessage);
        }
        
        sb.append('}');
        return sb.toString();
    }
}
