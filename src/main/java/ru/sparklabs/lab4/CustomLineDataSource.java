package ru.sparklabs.lab4;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.catalog.TableProvider;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsPushDownFilters;
import org.apache.spark.sql.sources.DataSourceRegister;
import org.apache.spark.sql.sources.EqualTo;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.sources.GreaterThan;
import org.apache.spark.sql.sources.GreaterThanOrEqual;
import org.apache.spark.sql.sources.LessThan;
import org.apache.spark.sql.sources.LessThanOrEqual;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.unsafe.types.UTF8String;
import org.apache.spark.util.SerializableConfiguration;
import ru.sparklabs.lab4.CustomLineFormat.Column;
import ru.sparklabs.lab4.CustomLineFormat.ColumnType;
import ru.sparklabs.lab4.CustomLineFormat.Header;
import ru.sparklabs.lab4.CustomLineFormat.Schema;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class CustomLineDataSource implements TableProvider, DataSourceRegister {

    @Override
    public String shortName() {
        return "customline";
    }

    @Override
    public StructType inferSchema(CaseInsensitiveStringMap options) {
        String path = options.get("path");
        if (path == null || path.isBlank()) {
            throw new IllegalArgumentException("Option 'path' is required");
        }
        return toSparkSchema(inferLineHeader(path).schema());
    }

    @Override
    public Table getTable(StructType schema, Transform[] partitioning, Map<String, String> properties) {
        String path = properties.get("path");
        if (path == null) {
            throw new IllegalArgumentException("Option 'path' is required");
        }
        return new CustomLineTable(path, inferLineHeader(path), hadoopConfiguration());
    }

    private static final class CustomLineTable implements SupportsRead {

        private final String path;
        private final Header header;
        private final Configuration configuration;

        private CustomLineTable(String path, Header header, Configuration configuration) {
            this.path = path;
            this.header = header;
            this.configuration = configuration;
        }

        @Override
        public String name() {
            return "customline(" + path + ")";
        }

        @Override
        public StructType schema() {
            return toSparkSchema(header.schema());
        }

        @Override
        public Map<String, String> properties() {
            Map<String, String> properties = new LinkedHashMap<>(header.metadata());
            properties.put("path", path);
            return Collections.unmodifiableMap(properties);
        }

        @Override
        public Set<TableCapability> capabilities() {
            return Set.of(TableCapability.BATCH_READ);
        }

        @Override
        public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
            return new CustomLineScanBuilder(path, header.schema(), configuration);
        }
    }

    private static final class CustomLineScanBuilder implements SupportsPushDownFilters {

        private final String path;
        private final Schema schema;
        private final Configuration configuration;
        private Filter[] pushedFilters = new Filter[0];

        private CustomLineScanBuilder(String path, Schema schema, Configuration configuration) {
            this.path = path;
            this.schema = schema;
            this.configuration = configuration;
        }

        @Override
        public Filter[] pushFilters(Filter[] filters) {
            List<Filter> supported = new ArrayList<>();
            for (Filter filter : filters) {
                if (isSupportedFilter(filter)) {
                    supported.add(filter);
                }
            }
            pushedFilters = supported.toArray(new Filter[0]);
            // Statistics prune files, but they do not replace row-level filtering.
            return filters;
        }

        @Override
        public Filter[] pushedFilters() {
            return pushedFilters;
        }

        @Override
        public Scan build() {
            return new CustomLineScan(path, schema, configuration, pushedFilters);
        }
    }

    private static final class CustomLineScan implements Scan {

        private final String path;
        private final Schema schema;
        private final Configuration configuration;
        private final Filter[] filters;

        private CustomLineScan(String path, Schema schema, Configuration configuration, Filter[] filters) {
            this.path = path;
            this.schema = schema;
            this.configuration = configuration;
            this.filters = filters;
        }

        @Override
        public StructType readSchema() {
            return toSparkSchema(schema);
        }

        @Override
        public Batch toBatch() {
            return new CustomLineBatch(path, schema, configuration, filters);
        }
    }

    private static final class CustomLineBatch implements Batch {

        private final String path;
        private final Schema schema;
        private final Configuration configuration;
        private final Filter[] filters;

        private CustomLineBatch(String path, Schema schema, Configuration configuration, Filter[] filters) {
            this.path = path;
            this.schema = schema;
            this.configuration = configuration;
            this.filters = filters;
        }

        @Override
        public InputPartition[] planInputPartitions() {
            try {
                List<String> files = listDataFiles(path, configuration);
                List<InputPartition> partitions = new ArrayList<>();
                for (String file : files) {
                    Header header = readLineHeader(file, configuration);
                    if (mayMatch(header.metadata(), filters)) {
                        partitions.add(new CustomLineInputPartition(file));
                    }
                }
                return partitions.toArray(new InputPartition[0]);
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot plan partitions for " + path, e);
            }
        }

        @Override
        public PartitionReaderFactory createReaderFactory() {
            return new CustomLinePartitionReaderFactory(schema, configuration);
        }
    }

    private record CustomLineInputPartition(String path) implements InputPartition {
    }

    private static final class CustomLinePartitionReaderFactory implements PartitionReaderFactory {

        private final Schema schema;
        private final SerializableConfiguration configuration;

        private CustomLinePartitionReaderFactory(Schema schema, Configuration configuration) {
            this.schema = schema;
            this.configuration = new SerializableConfiguration(configuration);
        }

        @Override
        public PartitionReader<InternalRow> createReader(InputPartition partition) {
            String path = ((CustomLineInputPartition) partition).path();
            try {
                return new CustomLinePartitionReader(path, schema, configuration.value());
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot open custom line file " + path, e);
            }
        }
    }

    private static final class CustomLinePartitionReader implements PartitionReader<InternalRow> {

        private final String path;
        private final Schema schema;
        private final BufferedReader reader;
        private InternalRow currentRow;
        private long lineNumber;

        private CustomLinePartitionReader(String path, Schema schema, Configuration configuration)
                throws IOException {
            this.path = path;
            this.schema = schema;
            Path hadoopPath = new Path(path);
            this.reader = new BufferedReader(new InputStreamReader(
                    hadoopPath.getFileSystem(configuration).open(hadoopPath), StandardCharsets.UTF_8));
            Header fileHeader = CustomLineFormat.readHeader(reader);
            lineNumber = 2 + fileHeader.metadata().size();
            if (!schema.equals(fileHeader.schema())) {
                reader.close();
                throw new IOException("Schema in " + path + " does not match the inferred schema");
            }
        }

        @Override
        public boolean next() throws IOException {
            String line;
            while ((line = readLine()) != null) {
                if (line.isEmpty()) {
                    continue;
                }
                try {
                    Object[] values = CustomLineFormat.parseRecord(line, schema);
                    for (int i = 0; i < values.length; i++) {
                        if (schema.columns().get(i).type() == ColumnType.STRING) {
                            values[i] = UTF8String.fromString((String) values[i]);
                        }
                    }
                    currentRow = new GenericInternalRow(values);
                    return true;
                } catch (RuntimeException e) {
                    throw new IOException("Cannot parse " + path + " at line " + lineNumber, e);
                }
            }
            return false;
        }

        @Override
        public InternalRow get() {
            return currentRow;
        }

        @Override
        public void close() throws IOException {
            reader.close();
        }

        private String readLine() throws IOException {
            String line = reader.readLine();
            if (line != null) {
                lineNumber++;
            }
            return line;
        }
    }

    private static boolean isSupportedFilter(Filter filter) {
        String column = filterColumn(filter);
        return (column.equals("orderId") || column.equals("quantity") || column.equals("amount"))
                && filterValue(filter) instanceof Number;
    }

    private static boolean mayMatch(Map<String, String> metadata, Filter[] filters) {
        for (Filter filter : filters) {
            if (!mayMatch(metadata, filter)) {
                return false;
            }
        }
        return true;
    }

    private static boolean mayMatch(Map<String, String> metadata, Filter filter) {
        String column = filterColumn(filter);
        String minText = metadata.get("stats." + column + ".min");
        String maxText = metadata.get("stats." + column + ".max");
        if (minText == null || maxText == null) {
            return true;
        }
        Number min = parseNumber(column, minText);
        Number max = parseNumber(column, maxText);
        Number value = (Number) filterValue(filter);
        if (filter instanceof EqualTo) {
            return compareNumbers(column, min, value) <= 0 && compareNumbers(column, max, value) >= 0;
        }
        if (filter instanceof GreaterThan) {
            return compareNumbers(column, max, value) > 0;
        }
        if (filter instanceof GreaterThanOrEqual) {
            return compareNumbers(column, max, value) >= 0;
        }
        if (filter instanceof LessThan) {
            return compareNumbers(column, min, value) < 0;
        }
        if (filter instanceof LessThanOrEqual) {
            return compareNumbers(column, min, value) <= 0;
        }
        return true;
    }

    private static String filterColumn(Filter filter) {
        if (filter instanceof EqualTo equalTo) {
            return equalTo.attribute();
        }
        if (filter instanceof GreaterThan greaterThan) {
            return greaterThan.attribute();
        }
        if (filter instanceof GreaterThanOrEqual greaterThanOrEqual) {
            return greaterThanOrEqual.attribute();
        }
        if (filter instanceof LessThan lessThan) {
            return lessThan.attribute();
        }
        if (filter instanceof LessThanOrEqual lessThanOrEqual) {
            return lessThanOrEqual.attribute();
        }
        return "";
    }

    private static Object filterValue(Filter filter) {
        if (filter instanceof EqualTo equalTo) {
            return equalTo.value();
        }
        if (filter instanceof GreaterThan greaterThan) {
            return greaterThan.value();
        }
        if (filter instanceof GreaterThanOrEqual greaterThanOrEqual) {
            return greaterThanOrEqual.value();
        }
        if (filter instanceof LessThan lessThan) {
            return lessThan.value();
        }
        if (filter instanceof LessThanOrEqual lessThanOrEqual) {
            return lessThanOrEqual.value();
        }
        return null;
    }

    private static Number parseNumber(String column, String value) {
        return switch (column) {
            case "orderId" -> Long.parseLong(value);
            case "quantity" -> Integer.parseInt(value);
            case "amount" -> Double.parseDouble(value);
            default -> throw new IllegalArgumentException("No statistics supported for " + column);
        };
    }

    private static int compareNumbers(String column, Number left, Number right) {
        return switch (column) {
            case "orderId" -> Long.compare(left.longValue(), right.longValue());
            case "quantity" -> Integer.compare(left.intValue(), right.intValue());
            case "amount" -> Double.compare(left.doubleValue(), right.doubleValue());
            default -> throw new IllegalArgumentException("No statistics supported for " + column);
        };
    }

    private static Header inferLineHeader(String path) {
        try {
            Configuration configuration = hadoopConfiguration();
            List<String> files = listDataFiles(path, configuration);
            return readLineHeader(files.get(0), configuration);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read custom line schema from " + path, e);
        }
    }

    private static Header readLineHeader(String file, Configuration configuration) throws IOException {
        Path path = new Path(file);
        FileSystem fileSystem = path.getFileSystem(configuration);
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                fileSystem.open(path), StandardCharsets.UTF_8))) {
            return CustomLineFormat.readHeader(reader);
        }
    }

    private static List<String> listDataFiles(String path, Configuration configuration) throws IOException {
        Path inputPath = new Path(path);
        FileSystem fileSystem = inputPath.getFileSystem(configuration);
        FileStatus status = fileSystem.getFileStatus(inputPath);
        List<FileStatus> files = new ArrayList<>();
        if (status.isFile()) {
            files.add(status);
        } else {
            for (FileStatus child : fileSystem.listStatus(inputPath)) {
                String name = child.getPath().getName();
                if (child.isFile() && name.endsWith(CustomLineFormat.FILE_EXTENSION)
                        && !name.startsWith(".") && !name.startsWith("_")) {
                    files.add(child);
                }
            }
        }
        if (files.isEmpty()) {
            throw new IOException("No " + CustomLineFormat.FILE_EXTENSION + " files found at " + path);
        }
        files.sort(Comparator.comparing(file -> file.getPath().toString()));
        List<String> result = new ArrayList<>();
        for (FileStatus file : files) {
            result.add(file.getPath().toString());
        }
        return result;
    }

    private static StructType toSparkSchema(Schema schema) {
        StructType result = new StructType();
        for (Column column : schema.columns()) {
            result = result.add(column.name(), switch (column.type()) {
                case LONG -> DataTypes.LongType;
                case STRING -> DataTypes.StringType;
                case INT -> DataTypes.IntegerType;
                case DOUBLE -> DataTypes.DoubleType;
                case BOOLEAN -> DataTypes.BooleanType;
            }, false);
        }
        return result;
    }

    private static Configuration hadoopConfiguration() {
        return SparkSession.active().sparkContext().hadoopConfiguration();
    }
}
