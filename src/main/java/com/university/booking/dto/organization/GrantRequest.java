package com.university.booking.dto.organization;

import com.university.booking.enums.AccessLevel;
import com.university.booking.enums.GrantTarget;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class GrantRequest {

    @NotNull
    private GrantTarget targetType;

    @NotBlank
    private String targetId;

    private AccessLevel level = AccessLevel.BOOK;
}
