package com.university.booking.dto.organization;

import lombok.Getter;
import lombok.Setter;

/** parentId = null — сделать организацию корневой. */
@Getter
@Setter
public class ParentRequest {

    private String parentId;
}
