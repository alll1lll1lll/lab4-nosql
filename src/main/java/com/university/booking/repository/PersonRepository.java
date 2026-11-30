package com.university.booking.repository;

import com.university.booking.model.Person;
import java.util.List;
import org.springframework.data.mongodb.repository.MongoRepository;

public interface PersonRepository extends MongoRepository<Person, String> {

    List<Person> findByMembershipsOrganizationId(String organizationId);
}