package com.kafkashield.tracking.query;

import java.util.Map;

/** Whitelisted sorting: user input is mapped to column names and never concatenated into SQL. */
public record SortSpec(String column, String direction) {

    private static final Map<String, String> COLUMNS = Map.of(
            "lastUpdated", "last_updated_timestamp",
            "producerTimestamp", "producer_timestamp",
            "consumerTimestamp", "consumer_timestamp",
            "status", "processing_status",
            "retryCount", "retry_count");

    public static final SortSpec DEFAULT = new SortSpec("last_updated_timestamp", "DESC");

    /** Accepts "field" or "field,asc|desc"; anything else is rejected. */
    public static SortSpec parse(String sort) {
        if (sort == null || sort.isBlank()) {
            return DEFAULT;
        }
        String[] parts = sort.split(",");
        String column = COLUMNS.get(parts[0].trim());
        if (column == null || parts.length > 2) {
            throw new IllegalArgumentException("Unsupported sort '" + sort + "'. Allowed fields: " + COLUMNS.keySet());
        }
        String dir = parts.length == 2 ? parts[1].trim().toUpperCase() : "DESC";
        if (!dir.equals("ASC") && !dir.equals("DESC")) {
            throw new IllegalArgumentException("Sort direction must be asc or desc");
        }
        return new SortSpec(column, dir);
    }
}
