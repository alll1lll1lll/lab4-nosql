package com.university.booking.model;

import com.university.booking.enums.PersonRole;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.springframework.data.annotation.Id;

import java.util.ArrayList;
import java.util.List;
import org.springframework.data.mongodb.core.mapping.Document;

@Document(collection = "persons")
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Person {

    @Id
    private String isuId;

    private String lastName;

    private String firstName;

    private String middleName;

    private PersonRole role;

    /** Членство в организациях: источник рёбер member_of графовой проекции (lab4). */
    @Builder.Default
    private List<Membership> memberships = new ArrayList<>();
}