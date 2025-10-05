package com.shubham.springbatchdemo.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.shubham.springbatchdemo.dto.UserRequestDto;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.springframework.batch.core.*;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.FileNotFoundException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Optional;
import static com.shubham.springbatchdemo.util.Constant.FILE_NAME_KEY;
import static com.shubham.springbatchdemo.util.Constant.JOB_NAME_KEY;

@RequiredArgsConstructor
@Service
public class BatchManagerService {

    private final JobLauncher userJobLauncher;
    private final Job userJob;
    private final JobExplorer jobExplorer;

    @SneakyThrows
    public Mono<String> launchJob(String processUUID, UserRequestDto userRequestDto) {
        userJobLauncher.run(userJob, buildJobParam(processUUID, userRequestDto));
        return Mono.just(processUUID);
    }

    public Mono<BatchStatus> getJobStatus(String processID) {
        return Mono.justOrEmpty(getJobExecution(processID))
                .map(JobExecution::getStatus);
    }

    public Flux<DataBuffer> getFile(String fileName) {
        if (fileName.isEmpty()) {
            return Flux.error(new RuntimeException("File not found"));
        }
        var filePath = Paths.get(System.getProperty("java.io.tmpdir"), fileName);
        if (!Files.exists(filePath)) {
            return Flux.error(new FileNotFoundException("File not found" + filePath));
        }
        return DataBufferUtils.read(
                filePath,
                new DefaultDataBufferFactory(),
                4096
        );

    }

    public Mono<String> getFileName(String processID) {
        return Mono.justOrEmpty(getJobExecution(processID))
                .flatMap(jobExecution -> jobExecution.getStepExecutions()
                        .stream()
                        .findFirst()
                        .map(stepExecution -> {
                            var context = stepExecution.getExecutionContext();
                            return context.containsKey(FILE_NAME_KEY) ? context.getString(FILE_NAME_KEY) : null;
                        })
                        .map(Mono::justOrEmpty)
                        .orElse(Mono.empty())
                );
    }

    @SneakyThrows
    private JobParameters buildJobParam(String processUUID, UserRequestDto userRequestDto) {
        return new JobParametersBuilder()
                .addString("processId", processUUID, true)
                .addString("request", new ObjectMapper().writeValueAsString(userRequestDto), false)
                .toJobParameters();


    }

    private JobExecution getJobExecution(String processId) {
        var lookupParam = new JobParametersBuilder()
                .addString("processId", processId)
                .toJobParameters();
        return Optional.ofNullable(jobExplorer.getJobInstance(JOB_NAME_KEY, lookupParam))
                .map(jobInstance -> jobExplorer.getJobExecution(jobInstance.getId()))
                .orElse(null);
    }
}
