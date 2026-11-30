package com.university.booking.enums;

/** Уровень права организации на помещение: BOOK — подавать заявки, MANAGE — ещё и одобрять. */
public enum AccessLevel {
    BOOK,
    MANAGE;

    public boolean covers(AccessLevel other) {
        return this == MANAGE || other == BOOK;
    }
}
