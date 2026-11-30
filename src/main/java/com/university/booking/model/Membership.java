package com.university.booking.model;

import com.university.booking.enums.MembershipRole;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDate;

/** Членство человека в организации (поле persons.memberships). */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class Membership {

    private String organizationId;
    private MembershipRole role;
    private LocalDate since;
}
