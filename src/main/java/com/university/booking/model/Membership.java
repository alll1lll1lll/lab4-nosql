package com.university.booking.model;

import com.university.booking.enums.MembershipRole;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDate;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class Membership {

    private String organizationId;
    private MembershipRole role;
    private LocalDate since;
}
