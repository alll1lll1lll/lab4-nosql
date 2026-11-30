package com.university.booking.model;

import com.university.booking.enums.OrganizationType;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

@Document(collection = "organizations")
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Organization {

    @Id
    private String id;

    private String name;

    private OrganizationType type;

    private String contact;

    private boolean active;

    /** Родительская организация: источник рёбер part_of (lab4). Права родителя наследуются. */
    private String parentId;

    /** Права на корпуса и помещения: источник рёбер can_access (lab4). */
    @Builder.Default
    private List<AccessGrant> grants = new ArrayList<>();

    @Builder.Default
    private OrganizationStats stats = new OrganizationStats();

    private LocalDateTime createdAt;
}