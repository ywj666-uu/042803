package com.scheduler.examples;

import com.scheduler.core.AbstractTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 简单任务示例
 * 演示基本的任务实现
 */
public class SimpleTask extends AbstractTask<String> {
    private static final Logger logger = LoggerFactory.getLogger(SimpleTask.class);

    private final String message;

    /**
     * 构造函数
     *
     * @param taskId   任务ID
     * @param taskName 任务名称
     * @param message  要打印的消息
     */
    public SimpleTask(String taskId, String taskName, String message) {
        super(taskId, taskName);
        this.message = message;
        this.setDescription("A simple task that prints a message");
    }

    @Override
    protected String execute() throws Exception {
        logger.info("Executing task: {} - {}", getTaskName(), message);
        
        // 模拟执行耗时
        Thread.sleep(100);
        
        String result = "Task " + getTaskName() + " completed with message: " + message;
        logger.info("Task result: {}", result);
        
        return result;
    }
}
