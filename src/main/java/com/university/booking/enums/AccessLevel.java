package com.university.booking.enums;

public enum AccessLevel {
    BOOK,
    MANAGE;

    public boolean covers(AccessLevel other) {
        return this == MANAGE || other == BOOK;
    }
}
