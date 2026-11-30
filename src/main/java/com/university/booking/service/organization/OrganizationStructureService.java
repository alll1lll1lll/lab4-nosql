package com.university.booking.service.organization;

import com.university.booking.enums.AccessLevel;
import com.university.booking.enums.GrantTarget;
import com.university.booking.enums.MembershipRole;
import com.university.booking.events.EventDraft;
import com.university.booking.events.EventPayload;
import com.university.booking.events.EventRecorder;
import com.university.booking.events.EventType;
import com.university.booking.exception.ConflictException;
import com.university.booking.exception.ResourceNotFoundException;
import com.university.booking.exception.ValidationException;
import com.university.booking.model.AccessGrant;
import com.university.booking.model.Membership;
import com.university.booking.model.Organization;
import com.university.booking.model.Person;
import com.university.booking.repository.OrganizationRepository;
import com.university.booking.repository.PersonRepository;
import com.university.booking.repository.RoomRepository;
import com.university.booking.service.person.PersonLookupService;
import com.university.booking.service.room.BuildingCatalog;
import lombok.RequiredArgsConstructor;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Структура доступа (lab4): иерархия организаций, права организаций на корпуса и помещения,
 * членство людей в организациях. Это исходные данные (MongoDB) для графовой проекции
 * «наследование прав доступа».
 */
@Service
@RequiredArgsConstructor
public class OrganizationStructureService {

    private final OrganizationRepository organizationRepository;
    private final PersonRepository personRepository;
    private final RoomRepository roomRepository;
    private final BuildingCatalog buildingCatalog;
    private final EventRecorder events;

    public Organization setParent(String id, String parentId, String actorId) {
        Organization org = organization(id);
        String parent = parentId == null || parentId.isBlank() ? null : parentId.trim();
        if (parent != null) {
            organization(parent);
            requireNoCycle(id, parent);
        }
        String before = org.getParentId();
        org.setParentId(parent);
        Organization saved = organizationRepository.save(org);
        events.record(EventDraft.of(EventType.ORGANIZATION_UPDATED, id, actorId,
                EventPayload.of("change", "parent", "from", before, "to", parent)));
        return saved;
    }

    public void requireNoCycle(String id, String parentId) {
        Set<String> seen = new HashSet<>();
        String current = parentId;
        while (current != null) {
            if (current.equals(id) || !seen.add(current)) {
                throw new ValidationException("Иерархия организаций не может содержать цикл: %s -> %s"
                        .formatted(id, parentId));
            }
            current = organizationRepository.findById(current).map(Organization::getParentId).orElse(null);
        }
    }

    public Organization addGrant(String id, GrantTarget targetType, String targetId, AccessLevel level,
                                 String actorId) {
        Organization org = organization(id);
        requireTarget(targetType, targetId);
        AccessLevel lvl = level == null ? AccessLevel.BOOK : level;
        org.getGrants().removeIf(g -> g.getTargetType() == targetType && g.getTargetId().equals(targetId));
        org.getGrants().add(new AccessGrant(targetType, targetId, lvl, actorId, LocalDateTime.now()));
        Organization saved = organizationRepository.save(org);
        events.record(EventDraft.of(EventType.ORGANIZATION_UPDATED, id, actorId, EventPayload.of(
                "change", "grant_added", "targetType", targetType, "targetId", targetId, "level", lvl)));
        return saved;
    }

    public Organization removeGrant(String id, GrantTarget targetType, String targetId, String actorId) {
        Organization org = organization(id);
        boolean removed = org.getGrants().removeIf(g -> g.getTargetType() == targetType
                && g.getTargetId().equals(targetId));
        if (!removed) {
            throw new ResourceNotFoundException(targetType + ":" + targetId);
        }
        Organization saved = organizationRepository.save(org);
        events.record(EventDraft.of(EventType.ORGANIZATION_UPDATED, id, actorId, EventPayload.of(
                "change", "grant_removed", "targetType", targetType, "targetId", targetId)));
        return saved;
    }

    @CacheEvict(cacheNames = PersonLookupService.CACHE_NAME, key = "#p1")
    public Person addMember(String organizationId, String personId, MembershipRole role, String actorId) {
        organization(organizationId);
        Person person = person(personId);
        MembershipRole r = role == null ? MembershipRole.MEMBER : role;
        person.getMemberships().removeIf(m -> m.getOrganizationId().equals(organizationId));
        person.getMemberships().add(new Membership(organizationId, r, LocalDate.now()));
        Person saved = personRepository.save(person);
        events.record(EventDraft.of(EventType.PERSON_UPDATED, personId, actorId, EventPayload.of(
                "change", "membership_added", "organizationId", organizationId, "role", r)));
        return saved;
    }

    @CacheEvict(cacheNames = PersonLookupService.CACHE_NAME, key = "#p1")
    public Person removeMember(String organizationId, String personId, String actorId) {
        Person person = person(personId);
        if (!person.getMemberships().removeIf(m -> Objects.equals(m.getOrganizationId(), organizationId))) {
            throw new ResourceNotFoundException(organizationId + "/" + personId);
        }
        Person saved = personRepository.save(person);
        events.record(EventDraft.of(EventType.PERSON_UPDATED, personId, actorId, EventPayload.of(
                "change", "membership_removed", "organizationId", organizationId)));
        return saved;
    }

    public List<Person> members(String organizationId) {
        organization(organizationId);
        return personRepository.findByMembershipsOrganizationId(organizationId);
    }

    /** Нельзя удалить организацию, у которой есть дочерние: оборвётся цепочка наследования. */
    public void requireNoChildren(String id) {
        if (organizationRepository.existsByParentId(id)) {
            throw new ConflictException("У организации %s есть дочерние организации".formatted(id));
        }
    }

    private void requireTarget(GrantTarget type, String targetId) {
        boolean exists = switch (type) {
            case BUILDING -> buildingCatalog.find(targetId).isPresent();
            case ROOM -> roomRepository.existsById(targetId);
        };
        if (!exists) {
            throw new ValidationException("Не найден объект права: %s %s".formatted(type, targetId));
        }
    }

    private Organization organization(String id) {
        return organizationRepository.findById(id).orElseThrow(() -> new ResourceNotFoundException(id));
    }

    private Person person(String id) {
        return personRepository.findById(id).orElseThrow(() -> new ResourceNotFoundException(id));
    }
}
