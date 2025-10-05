package com.shubham.springbatchdemo.config;

import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.launch.support.TaskExecutorJobLauncher;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.ThreadPoolExecutor;

@Configuration
@EnableAsync
public class BatchConfig {

    @Bean
    public ThreadPoolTaskExecutor threadPoolTaskExecutor(){
        var executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(1);
        executor.setMaxPoolSize(1);
        executor.setQueueCapacity(2);
        executor.setThreadNamePrefix("spring-batch");
        executor.setRejectedExecutionHandler((runnable, exec) -> {
            throw new RuntimeException("Max running + queued jobs reached. Try later!");
        });
        executor.initialize();
        return executor;
    }

    @Bean
    public JobLauncher userJobLauncher(JobRepository jobRepository, ThreadPoolTaskExecutor threadPoolTaskExecutor) throws Exception{
        var launcher = new TaskExecutorJobLauncher();
        launcher.setJobRepository(jobRepository);
        launcher.setTaskExecutor(threadPoolTaskExecutor);
        launcher.afterPropertiesSet();
        return launcher;
    }

}
