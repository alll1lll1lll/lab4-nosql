package com.university.booking.graph;

/** Ошибка выполнения запроса на JanusGraph Server (превращается в HTTP 503). */
public class GraphException extends RuntimeException {

    public GraphException(String message, Throwable cause) {
        super(message, cause);
    }
}
