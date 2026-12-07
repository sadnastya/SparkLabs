package ru.sparklabs.lab4;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.io.BufferedReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

public final class Lab4App {

    private Lab4App() {
    }

    public static void main(String[] args) throws Exception {
        Path file = args.length == 0
                ? Path.of("target/lab4/sample.slf")
                : Path.of(args[0]);
        CustomLineWriter.writeSample(file);
        System.out.println("Sample written to " + file.toAbsolutePath());
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            CustomLineFormat.Header header = CustomLineFormat.readHeader(reader);
            System.out.println("Header metadata: " + header.metadata());
        }

        SparkSession spark = SparkSession.builder()
                .appName("Lab4App")
                .getOrCreate();
        try {
            Dataset<Row> records = spark.read()
                    .format("customline")
                    .load(file.toAbsolutePath().toString());
            records.printSchema();
            records.show(50, false);

            Dataset<Row> noMatches = records.filter("amount > 2000");
            System.out.println("Filter: amount > 2000");
            System.out.println("Partitions after pruning: " + noMatches.rdd().getNumPartitions());
            noMatches.show();

            Dataset<Row> matchingOrders = records.filter("orderId >= 1010 AND quantity >= 2");
            System.out.println("Filter: orderId >= 1010 AND quantity >= 2");
            System.out.println("Partitions after pruning: " + matchingOrders.rdd().getNumPartitions());
            matchingOrders.show();
        } finally {
            spark.stop();
        }
    }
}
