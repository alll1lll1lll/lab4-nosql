package com.university.booking.dto.organization;

import com.university.booking.enums.MembershipRole;
import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class MembershipRequest {

    @NotBlank
    private String personId;

    private MembershipRole role = MembershipRole.MEMBER;
}
