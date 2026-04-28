package com.scheduler.examples;

import com.scheduler.core.AbstractTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 可重试任务示例
 * 演示任务重试机制
 */
public class RetryableTask extends AbstractTask<String> {
    private static final Logger logger = LoggerFactory.getLogger(RetryableTask.class);

    /**
     * 失败次数计数器
     */
    private final AtomicInteger failCount;

    /**
     * 成功之前需要失败的次数
     */
    private final int failBeforeSuccess;

    /**
     * 构造函数
     *
     * @param taskId           任务ID
     * @param taskName         任务名称
     * @param failBeforeSuccess 成功之前需要失败的次数
     */
    public RetryableTask(String taskId, String taskName, int failBeforeSuccess) {
        super(taskId, taskName);
        this.failCount = new AtomicInteger(0);
        this.failBeforeSuccess = failBeforeSuccess;
        this.setDescription("A task that fails " + failBeforeSuccess + " times before succeeding");
    }

    @Override
    protected String execute() throws Exception {
        int currentFail = failCount.incrementAndGet();
        int retryCount = getContext().getRetryCount();
        
        logger.info("Executing task: {}, failCount: {}, retryCount: {}", 
                getTaskName(), currentFail, retryCount);

        // 模拟执行耗时
        Thread.sleep(200);

        // 在前 failBeforeSuccess 次执行中抛出异常
        if (currentFail <= failBeforeSuccess) {
            String errorMsg = "Simulated failure " + currentFail + " of " + failBeforeSuccess;
            logger.warn("Task {} failed: {}", getTaskName(), errorMsg);
            throw new RuntimeException(errorMsg);
        }

        // 执行成功
        String result = "Task " + getTaskName() + " succeeded after " + (currentFail - 1) + " failures";
        logger.info("Task {} succeeded! Result: {}", getTaskName(), result);
        
        return result;
    }

    /**
     * 获取失败次数
     *
     * @return 失败次数
     */
    public int getFailCount() {
        return failCount.get();
    }
}
