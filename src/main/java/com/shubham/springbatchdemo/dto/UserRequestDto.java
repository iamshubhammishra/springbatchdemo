package com.shubham.springbatchdemo.dto;

import lombok.Builder;

@Builder
public record UserRequestDto(
        String firstName,
        String middleName,
        String lastName,
        String age,
        String gender,
        String flatNo,
        String societyName,
        String area,
        String city,
        String state,
        String pincode
) {}
