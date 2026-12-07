package ru.sparklabs.lab4;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** File layout: magic line, custom @key=value lines, schema line, then tab-separated records. */
public final class CustomLineFormat {

    public static final String MAGIC = "SPARKLABS-LINE-2";
    public static final String FILE_EXTENSION = ".slf";

    private CustomLineFormat() {
    }

    public enum ColumnType {
        LONG("long"),
        STRING("string"),
        INT("int"),
        DOUBLE("double"),
        BOOLEAN("boolean");

        private final String headerName;

        ColumnType(String headerName) {
            this.headerName = headerName;
        }

        static ColumnType fromHeaderName(String headerName) {
            for (ColumnType type : values()) {
                if (type.headerName.equals(headerName)) {
                    return type;
                }
            }
            throw new IllegalArgumentException("Unsupported column type: " + headerName);
        }
    }

    public record Column(String name, ColumnType type) implements Serializable {
    }

    public record Schema(List<Column> columns) implements Serializable {

        public Schema {
            if (columns == null || columns.isEmpty()) {
                throw new IllegalArgumentException("Schema must contain at least one column");
            }
            Set<String> names = new HashSet<>();
            for (Column column : columns) {
                validateColumn(column);
                if (!names.add(column.name())) {
                    throw new IllegalArgumentException("Duplicate column: " + column.name());
                }
            }
            columns = List.copyOf(columns);
        }

        static Schema fromHeader(String header) {
            String[] definitions = header.split("\t", -1);
            List<Column> columns = new ArrayList<>();
            for (String definition : definitions) {
                int separator = definition.lastIndexOf(':');
                if (separator <= 0 || separator == definition.length() - 1) {
                    throw new IllegalArgumentException("Invalid column definition: " + definition);
                }
                String name = definition.substring(0, separator);
                ColumnType type = ColumnType.fromHeaderName(definition.substring(separator + 1));
                columns.add(new Column(name, type));
            }
            return new Schema(columns);
        }

        String toHeader() {
            List<String> definitions = new ArrayList<>();
            for (Column column : columns) {
                definitions.add(column.name() + ":" + column.type().headerName);
            }
            return String.join("\t", definitions);
        }

        private static void validateColumn(Column column) {
            if (column == null || column.name() == null || column.name().isBlank()
                    || column.type() == null) {
                throw new IllegalArgumentException("Column name and type are required");
            }
            if (column.name().chars().anyMatch(c -> c == ':' || c == '\t' || c == '\r' || c == '\n')) {
                throw new IllegalArgumentException("Column name contains a reserved character: " + column.name());
            }
        }
    }

    public record Header(Schema schema, Map<String, String> metadata) {

        public Header {
            if (schema == null || metadata == null) {
                throw new IllegalArgumentException("Schema and metadata are required");
            }
            Map<String, String> copy = new LinkedHashMap<>();
            for (Map.Entry<String, String> entry : metadata.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue();
                if (key == null || key.isBlank() || value == null
                        || key.chars().anyMatch(c -> c == '=' || c == '\r' || c == '\n')
                        || value.chars().anyMatch(c -> c == '\r' || c == '\n')) {
                    throw new IllegalArgumentException("Invalid metadata entry");
                }
                copy.put(key, value);
            }
            metadata = Collections.unmodifiableMap(copy);
        }
    }

    public static Header readHeader(BufferedReader reader) throws IOException {
        String magic = reader.readLine();
        if (!MAGIC.equals(magic)) {
            throw new IOException("Invalid custom line file: missing " + MAGIC + " header");
        }
        Map<String, String> metadata = new LinkedHashMap<>();
        String line;
        while ((line = reader.readLine()) != null) {
            if (!line.startsWith("@")) {
                try {
                    return new Header(Schema.fromHeader(line), metadata);
                } catch (IllegalArgumentException e) {
                    throw new IOException("Invalid schema header: " + line, e);
                }
            }
            int separator = line.indexOf('=');
            if (separator <= 1) {
                throw new IOException("Invalid metadata line: " + line);
            }
            String key = line.substring(1, separator);
            String value = line.substring(separator + 1);
            if (metadata.putIfAbsent(key, value) != null) {
                throw new IOException("Duplicate metadata key: " + key);
            }
        }
        throw new IOException("Invalid custom line file: missing schema header");
    }

    public static String formatRecord(Schema schema, Object[] values) {
        if (values == null || values.length != schema.columns().size()) {
            throw new IllegalArgumentException("Record must contain " + schema.columns().size() + " values");
        }
        String[] fields = new String[values.length];
        for (int i = 0; i < values.length; i++) {
            fields[i] = escape(formatValue(schema.columns().get(i), values[i]));
        }
        return String.join("\t", fields);
    }

    public static Object[] parseRecord(String line, Schema schema) {
        String[] fields = line.split("\t", -1);
        if (fields.length != schema.columns().size()) {
            throw new IllegalArgumentException(
                    "Expected " + schema.columns().size() + " fields, but found " + fields.length);
        }
        Object[] values = new Object[fields.length];
        for (int i = 0; i < fields.length; i++) {
            values[i] = parseValue(schema.columns().get(i), unescape(fields[i]));
        }
        return values;
    }

    private static String formatValue(Column column, Object value) {
        if (value == null) {
            throw new IllegalArgumentException("Null is not supported for column " + column.name());
        }
        boolean valid = switch (column.type()) {
            case LONG -> value instanceof Long;
            case STRING -> value instanceof String;
            case INT -> value instanceof Integer;
            case DOUBLE -> value instanceof Double;
            case BOOLEAN -> value instanceof Boolean;
        };
        if (!valid) {
            throw new IllegalArgumentException(
                    "Column " + column.name() + " expects " + column.type().headerName);
        }
        return value.toString();
    }

    private static Object parseValue(Column column, String value) {
        return switch (column.type()) {
            case LONG -> Long.parseLong(value);
            case STRING -> value;
            case INT -> Integer.parseInt(value);
            case DOUBLE -> Double.parseDouble(value);
            case BOOLEAN -> parseBoolean(value);
        };
    }

    private static Boolean parseBoolean(String value) {
        if (value.equals("true") || value.equals("false")) {
            return Boolean.parseBoolean(value);
        }
        throw new IllegalArgumentException("Invalid boolean value: " + value);
    }

    private static String escape(String value) {
        StringBuilder result = new StringBuilder();
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\' -> result.append("\\\\");
                case '\t' -> result.append("\\t");
                case '\r' -> result.append("\\r");
                case '\n' -> result.append("\\n");
                default -> result.append(c);
            }
        }
        return result.toString();
    }

    private static String unescape(String value) {
        StringBuilder result = new StringBuilder();
        boolean escaped = false;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!escaped) {
                if (c == '\\') {
                    escaped = true;
                } else {
                    result.append(c);
                }
            } else {
                switch (c) {
                    case '\\' -> result.append('\\');
                    case 't' -> result.append('\t');
                    case 'r' -> result.append('\r');
                    case 'n' -> result.append('\n');
                    default -> throw new IllegalArgumentException("Unknown escape sequence: \\" + c);
                }
                escaped = false;
            }
        }
        if (escaped) {
            throw new IllegalArgumentException("Incomplete escape sequence");
        }
        return result.toString();
    }
}
