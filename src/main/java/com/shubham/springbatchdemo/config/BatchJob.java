package com.shubham.springbatchdemo.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.shubham.springbatchdemo.dto.UserRequestDto;
import lombok.SneakyThrows;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.nio.file.Files;

import static com.shubham.springbatchdemo.util.Constant.*;

@Configuration
public class BatchJob {

    @Bean
    public Job userJob(JobRepository jobRepository, Step saveUser) {
        return new JobBuilder(JOB_NAME_KEY, jobRepository)
                .start(saveUser)
                .build();
    }

    @Bean
    public Step saveUser(JobRepository jobRepository, PlatformTransactionManager transactionManager){
        // here you can simulate heavy processing
        return new StepBuilder(STEP_NAME_KEY, jobRepository)
                .tasklet((contribution, chunkContext) -> {
                    var requestJson = extractRequest(chunkContext);
                    var fileName = saveInToFile(requestJson);
                    chunkContext.getStepContext()
                            .getStepExecution()
                            .getExecutionContext()
                            .put(FILE_NAME_KEY, fileName);
                    return RepeatStatus.FINISHED;
                }, transactionManager)
                .build();

    }

    private String extractRequest(ChunkContext chunkContext) throws JsonProcessingException {
        return chunkContext.getStepContext()
                .getJobParameters()
                .get("request")
                .toString();
    }

    @SneakyThrows
    private String saveInToFile(String requestJson) {
        var mapper = new ObjectMapper();
        var userRequest = mapper.readValue(requestJson, UserRequestDto.class);

        var tempFile = Files.createTempFile("user_request_", ".csv").toFile();
        var transformed = transformUserRequest(userRequest);
        try (var writer = new PrintWriter(new FileWriter(tempFile))) {
            writer.println("firstName,middleName,lastName,age,gender,flatNo,societyName,area,city,state,pincode,fullName");

            writer.printf("%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s%n",
                    transformed.firstName(),
                    transformed.middleName(),
                    transformed.lastName(),
                    transformed.age(),
                    transformed.gender(),
                    transformed.flatNo(),
                    transformed.societyName(),
                    transformed.area(),
                    transformed.city(),
                    transformed.state(),
                    transformed.pincode()
            );
        }
        return tempFile.getName();
    }

    private UserRequestDto transformUserRequest(UserRequestDto userRequest) {
        return UserRequestDto.builder()
                .firstName(userRequest.firstName().toUpperCase())
                .middleName(userRequest.middleName().toUpperCase())
                .lastName(userRequest.lastName().toUpperCase())
                .age(userRequest.age())
                .gender(userRequest.gender().toUpperCase())
                .flatNo(userRequest.flatNo().toUpperCase())
                .societyName(userRequest.societyName().toUpperCase())
                .area(userRequest.area().toUpperCase())
                .city(userRequest.city().toUpperCase())
                .state(userRequest.state().toUpperCase())
                .pincode(userRequest.pincode())
                .build();
    }

}
