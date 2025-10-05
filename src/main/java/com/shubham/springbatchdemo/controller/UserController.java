package com.shubham.springbatchdemo.controller;

import com.shubham.springbatchdemo.dto.UserRequestDto;
import com.shubham.springbatchdemo.service.BatchManagerService;
import lombok.RequiredArgsConstructor;
import org.springframework.batch.core.BatchStatus;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@RestController
@RequiredArgsConstructor
public class UserController {
    private final BatchManagerService batchManagerService;

    @PostMapping("addUser")

    public Mono<String> saveUser(@RequestBody UserRequestDto userRequestDto) {
        return batchManagerService.launchJob(UUID.randomUUID().toString(), userRequestDto);
    }

    @GetMapping("/status/{jobId}")
    public Mono<BatchStatus> getJobStatus(@PathVariable String jobId) {
        return batchManagerService.getJobStatus(jobId);
    }

    @GetMapping("/file/{processId}")
    public Flux<DataBuffer> getFile(@PathVariable String processId) {
        return batchManagerService.getFileName(processId).flatMapMany(batchManagerService::getFile);
    }
}
