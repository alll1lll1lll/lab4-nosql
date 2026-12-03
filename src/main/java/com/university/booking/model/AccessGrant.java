package com.university.booking.model;

import com.university.booking.enums.AccessLevel;
import com.university.booking.enums.GrantTarget;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class AccessGrant {

    private GrantTarget targetType;
    private String targetId;
    private AccessLevel level;
    private String grantedBy;
    private LocalDateTime grantedAt;
}
