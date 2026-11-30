package com.university.booking.controller;

import com.university.booking.dto.organization.GrantRequest;
import com.university.booking.dto.organization.MembershipRequest;
import com.university.booking.dto.organization.OrganizationRequest;
import com.university.booking.dto.organization.ParentRequest;
import com.university.booking.enums.GrantTarget;
import com.university.booking.model.Person;
import com.university.booking.service.organization.OrganizationStructureService;
import com.university.booking.web.PersonAuthInterceptor;
import org.springframework.web.bind.annotation.RequestAttribute;
import com.university.booking.model.Organization;
import com.university.booking.service.organization.OrganizationService;
import com.university.booking.web.AdminOnly;
import jakarta.validation.Valid;
import java.util.List;
import lombok.AllArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/organizations")
@AllArgsConstructor
public class OrganizationController {

    private final OrganizationService organizationService;
    private final OrganizationStructureService structureService;

    @GetMapping
    public ResponseEntity<List<Organization>> getAll() {
        return ResponseEntity.ok(organizationService.getAll());
    }

    @GetMapping("/{id}")
    public ResponseEntity<Organization> getById(@PathVariable("id") String id) {
        return ResponseEntity.ok(organizationService.get(id));
    }

    @AdminOnly
    @PostMapping
    public ResponseEntity<Organization> create(@Valid @RequestBody OrganizationRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(organizationService.create(request));
    }

    @AdminOnly
    @PutMapping("/{id}")
    public ResponseEntity<Organization> update(@PathVariable("id") String id,
                                               @Valid @RequestBody OrganizationRequest request) {
        return ResponseEntity.ok(organizationService.update(id, request));
    }

    @AdminOnly
    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable("id") String id) {
        organizationService.delete(id);
        return ResponseEntity.noContent().build();
    }

    // ---- lab4: структура доступа (источник графовой проекции) ----

    @AdminOnly
    @PutMapping("/{id}/parent")
    public ResponseEntity<Organization> setParent(
            @RequestAttribute(PersonAuthInterceptor.PERSON_ID_ATTRIBUTE) String actorId,
            @PathVariable("id") String id, @RequestBody ParentRequest request) {
        return ResponseEntity.ok(structureService.setParent(id, request.getParentId(), actorId));
    }

    @AdminOnly
    @PostMapping("/{id}/grants")
    public ResponseEntity<Organization> addGrant(
            @RequestAttribute(PersonAuthInterceptor.PERSON_ID_ATTRIBUTE) String actorId,
            @PathVariable("id") String id, @Valid @RequestBody GrantRequest request) {
        return ResponseEntity.ok(structureService.addGrant(id, request.getTargetType(), request.getTargetId(),
                request.getLevel(), actorId));
    }

    @AdminOnly
    @DeleteMapping("/{id}/grants/{targetType}/{targetId}")
    public ResponseEntity<Organization> removeGrant(
            @RequestAttribute(PersonAuthInterceptor.PERSON_ID_ATTRIBUTE) String actorId,
            @PathVariable("id") String id, @PathVariable("targetType") GrantTarget targetType,
            @PathVariable("targetId") String targetId) {
        return ResponseEntity.ok(structureService.removeGrant(id, targetType, targetId, actorId));
    }

    @GetMapping("/{id}/members")
    public ResponseEntity<List<Person>> members(@PathVariable("id") String id) {
        return ResponseEntity.ok(structureService.members(id));
    }

    @AdminOnly
    @PostMapping("/{id}/members")
    public ResponseEntity<Person> addMember(
            @RequestAttribute(PersonAuthInterceptor.PERSON_ID_ATTRIBUTE) String actorId,
            @PathVariable("id") String id, @Valid @RequestBody MembershipRequest request) {
        return ResponseEntity.ok(structureService.addMember(id, request.getPersonId(), request.getRole(), actorId));
    }

    @AdminOnly
    @DeleteMapping("/{id}/members/{personId}")
    public ResponseEntity<Person> removeMember(
            @RequestAttribute(PersonAuthInterceptor.PERSON_ID_ATTRIBUTE) String actorId,
            @PathVariable("id") String id, @PathVariable("personId") String personId) {
        return ResponseEntity.ok(structureService.removeMember(id, personId, actorId));
    }
}
