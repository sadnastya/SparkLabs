package ru.sparklabs.lab4;

import ru.sparklabs.lab4.CustomLineFormat.Column;
import ru.sparklabs.lab4.CustomLineFormat.ColumnType;
import ru.sparklabs.lab4.CustomLineFormat.Header;
import ru.sparklabs.lab4.CustomLineFormat.Schema;

import java.io.BufferedWriter;
import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class CustomLineWriter implements Closeable {

    private final Header header;
    private final BufferedWriter writer;

    public CustomLineWriter(Path file, Schema schema) throws IOException {
        this(file, new Header(schema, Map.of()));
    }

    public CustomLineWriter(Path file, Header header) throws IOException {
        this.header = header;
        Files.createDirectories(file.toAbsolutePath().getParent());
        this.writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8);
        writer.write(CustomLineFormat.MAGIC);
        writer.newLine();
        for (Map.Entry<String, String> entry : header.metadata().entrySet()) {
            writer.write("@" + entry.getKey() + "=" + entry.getValue());
            writer.newLine();
        }
        writer.write(header.schema().toHeader());
        writer.newLine();
    }

    public void writeRecord(Object... values) throws IOException {
        writer.write(CustomLineFormat.formatRecord(header.schema(), values));
        writer.newLine();
    }

    @Override
    public void close() throws IOException {
        writer.close();
    }

    public static void writeSample(Path file) throws IOException {
        Schema schema = new Schema(List.of(
                new Column("orderId", ColumnType.LONG),
                new Column("customer", ColumnType.STRING),
                new Column("country", ColumnType.STRING),
                new Column("product", ColumnType.STRING),
                new Column("quantity", ColumnType.INT),
                new Column("amount", ColumnType.DOUBLE),
                new Column("paid", ColumnType.BOOLEAN)));
        Object[][] records = {
                {1001L, "Alice", "Germany", "Laptop", 1, 1299.90, true},
                {1002L, "Bob", "France", "Coffee grinder", 2, 89.50, true},
                {1003L, "Carol", "Spain", "Desk chair", 1, 149.99, false},
                {1004L, "David", "Italy", "Monitor", 2, 219.00, true},
                {1005L, "Emma", "Germany", "Keyboard", 1, 79.90, true},
                {1006L, "Frank", "France", "Mouse", 2, 24.50, false},
                {1007L, "Grace", "Spain", "Headphones", 1, 129.00, true},
                {1008L, "Henry", "Italy", "Tablet", 1, 349.99, true},
                {1009L, "Irene", "Germany", "Printer", 1, 189.00, false},
                {1010L, "Jack", "France", "Webcam", 2, 59.90, true},
                {1011L, "Karen", "Spain", "Laptop stand", 1, 45.00, true},
                {1012L, "Leo", "Italy", "SSD 1TB", 2, 109.99, true},
                {1013L, "Mia", "Germany", "Desk lamp", 3, 32.50, false},
                {1014L, "Noah", "France", "Speakers", 1, 99.00, true},
                {1015L, "Olivia", "Spain", "Router", 1, 84.99, true}
        };

        Map<String, String> metadata = new LinkedHashMap<>();
        metadata.put("dataset", "orders");
        metadata.put("description", "Sample orders for the custom line format");
        metadata.put("createdBy", "CustomLineWriter");
        metadata.put("source", "lab4");
        metadata.put("rowCount", String.valueOf(records.length));
        addMinMax(metadata, records, 0, "orderId");
        addMinMax(metadata, records, 4, "quantity");
        addMinMax(metadata, records, 5, "amount");

        try (CustomLineWriter writer = new CustomLineWriter(file, new Header(schema, metadata))) {
            for (Object[] record : records) {
                writer.writeRecord(record);
            }
        }
    }

    private static void addMinMax(Map<String, String> metadata, Object[][] records,
                                  int columnIndex, String columnName) {
        Number min = (Number) records[0][columnIndex];
        Number max = min;
        for (int i = 1; i < records.length; i++) {
            Number value = (Number) records[i][columnIndex];
            if (compare(value, min) < 0) {
                min = value;
            }
            if (compare(value, max) > 0) {
                max = value;
            }
        }
        metadata.put("stats." + columnName + ".min", min.toString());
        metadata.put("stats." + columnName + ".max", max.toString());
    }

    private static int compare(Number left, Number right) {
        if (left instanceof Double) {
            return Double.compare(left.doubleValue(), right.doubleValue());
        }
        if (left instanceof Long) {
            return Long.compare(left.longValue(), right.longValue());
        }
        return Integer.compare(left.intValue(), right.intValue());
    }

    public static void main(String[] args) throws IOException {
        Path file = args.length == 0 ? Path.of("sample.slf") : Path.of(args[0]);
        writeSample(file);
        System.out.println("Sample written to " + file.toAbsolutePath());
    }
}
