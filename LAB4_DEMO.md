# Лабораторная 4: собственный формат и Spark DataSource V2

Проект реализует текстовый формат `.slf`, standalone writer и batch-коннектор для
Apache Spark 4.0.1. Дополнительно в заголовок файла записываются пользовательские
метаданные и статистики `min/max`, которые используются для filter pushdown и
пропуска файлов при построении Spark-партиций.

Основной класс демонстрации:
[`Lab4App`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L12-L51).

---

# 1. Что показывать на demo

## 1.1. Подготовка

Все команды выполняются из корня проекта:

```bash
cd /home/lissa/IdeaProjects/SparkLabs
```

Используются Java 17+, Maven и локальный дистрибутив Spark 4.0.1 из `spark-dist`.
Версия Java для байткода и версия Spark заданы в
[`pom.xml:16-18`](pom.xml#L16-L18).

Собрать проект:

```bash
mvn -s .mvn/settings-central.xml clean package
```

Ожидаемый признак успеха:

```text
BUILD SUCCESS
```

После сборки приложение находится в `target/spark-labs.jar`.

## 1.2. Отдельно показать standalone writer

Этот шаг необязателен, поскольку основное demo само вызывает writer. Он полезен,
если нужно отдельно доказать, что writer работает без запуска Spark:

```bash
java -cp target/spark-labs.jar \
  ru.sparklabs.lab4.CustomLineWriter \
  target/lab4/orders.slf
```

Точка входа writer:
[`CustomLineWriter.main()`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L122-L126).
Она вызывает `writeSample()`, который создаёт схему, записи, метаданные и статистики.

Ожидаемый вывод:

```text
Sample written to /home/lissa/IdeaProjects/SparkLabs/target/lab4/orders.slf
```

Показать весь заголовок файла:

```bash
head -n 13 target/lab4/orders.slf
```

Ожидаемый результат:

```text
SPARKLABS-LINE-2
@dataset=orders
@description=Sample orders for the custom line format
@createdBy=CustomLineWriter
@source=lab4
@rowCount=15
@stats.orderId.min=1001
@stats.orderId.max=1015
@stats.quantity.min=1
@stats.quantity.max=3
@stats.amount.min=24.5
@stats.amount.max=1299.9
orderId:long	customer:string	country:string	product:string	quantity:int	amount:double	paid:boolean
```

Что здесь важно показать:

- первая строка фиксирует версию формата;
- строки, начинающиеся с `@`, содержат произвольные метаданные;
- `@rowCount=15` и шесть `stats.*` вычислены по реальным записям;
- последняя строка заголовка содержит имена и типы семи колонок;
- после заголовка каждая физическая строка является одной записью.

Показать заголовок вместе с первыми записями:

```bash
head -n 17 target/lab4/orders.slf
```

## 1.3. Запустить основное demo

```bash
./spark-dist/bin/spark-submit \
  --master 'local[*]' \
  --class ru.sparklabs.lab4.Lab4App \
  target/spark-labs.jar
```

Demo использует `local[*]`, потому что writer создаёт локальный файл, который должен
быть доступен Spark при чтении. По умолчанию создаётся `target/lab4/sample.slf`.
Можно передать другой локальный путь аргументом после имени jar:

```bash
./spark-dist/bin/spark-submit \
  --master 'local[*]' \
  --class ru.sparklabs.lab4.Lab4App \
  target/spark-labs.jar \
  /tmp/orders.slf
```

Выбор пути находится в
[`Lab4App.main():18-20`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L18-L20).

## 1.4. Шаг 1: создание файла

Вызов находится в
[`Lab4App.java:21`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L21-L22):

```java
CustomLineWriter.writeSample(file);
```

Последовательность внутри writer:

1. Создаётся схема из семи колонок —
   [`CustomLineWriter.java:52-59`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L52-L59).
2. Подготавливаются 15 записей —
   [`CustomLineWriter.java:60-76`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L60-L76).
3. Заполняются обычные метаданные —
   [`CustomLineWriter.java:78-83`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L78-L83).
4. Вычисляются `min/max` для `orderId`, `quantity`, `amount` —
   [`CustomLineWriter.java:84-86`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L84-L86).
5. Конструктор записывает версию, метаданные и схему —
   [`CustomLineWriter.java:27-39`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L27-L39).
6. Цикл записывает все записи —
   [`CustomLineWriter.java:88-92`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L88-L92).

В логе это отображается строкой:

```text
Sample written to /home/lissa/IdeaProjects/SparkLabs/target/lab4/sample.slf
```

## 1.5. Шаг 2: чтение пользовательских метаданных

До создания `SparkSession` demo открывает файл обычным `BufferedReader` и вызывает
`CustomLineFormat.readHeader()`:
[`Lab4App.java:23-26`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L23-L26).

Это доказывает, что метаданные действительно прочитаны из созданного файла, а не
просто оставлены в памяти writer.

Ожидаемый вывод:

```text
Header metadata: {dataset=orders, description=Sample orders for the custom line format, createdBy=CustomLineWriter, source=lab4, rowCount=15, stats.orderId.min=1001, stats.orderId.max=1015, stats.quantity.min=1, stats.quantity.max=3, stats.amount.min=24.5, stats.amount.max=1299.9}
```

## 1.6. Шаг 3: подключение источника к Spark

Создание сессии:
[`Lab4App.java:28-30`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L28-L30).

Чтение источника:
[`Lab4App.java:32-34`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L32-L34):

```java
Dataset<Row> records = spark.read()
        .format("customline")
        .load(file.toAbsolutePath().toString());
```

Что происходит внутри Spark:

1. По имени `customline` находится зарегистрированный `CustomLineDataSource`.
2. `TableProvider.inferSchema()` читает заголовок и возвращает Spark `StructType` —
   [`CustomLineDataSource.java:60-66`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L60-L66).
3. `TableProvider.getTable()` создаёт объект таблицы —
   [`CustomLineDataSource.java:69-75`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L69-L75).
4. `load()` возвращает ленивый `Dataset<Row>`: записи файла ещё не читаются.

В системных логах можно показать запуск нужной версии Spark и приложения:

```text
INFO SparkContext: Running Spark version 4.0.1
INFO SparkContext: Submitted application: Lab4App
```

## 1.7. Шаг 4: автоматически выведенная схема

Вызов:
[`Lab4App.java:35`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L35).

```java
records.printSchema();
```

Ожидаемый вывод:

```text
root
 |-- orderId: long (nullable = false)
 |-- customer: string (nullable = false)
 |-- country: string (nullable = false)
 |-- product: string (nullable = false)
 |-- quantity: integer (nullable = false)
 |-- amount: double (nullable = false)
 |-- paid: boolean (nullable = false)
```

Схема не передаётся в `spark.read()` из приложения. Она получена из строки
заголовка `.slf`. Преобразование типов выполняет
[`toSparkSchema()`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L450-L462).

`printSchema()` показывает схему, но не запускает чтение всех записей и Spark job.

## 1.8. Шаг 5: batch-чтение всех записей

Вызов:
[`Lab4App.java:36`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L36).

```java
records.show(50, false);
```

`show()` — action, поэтому здесь Spark строит scan, планирует партиции, запускает
reader и получает записи. Цепочка вызовов:

```text
CustomLineTable.newScanBuilder()
  -> CustomLineScanBuilder.build()
  -> CustomLineScan.toBatch()
  -> CustomLineBatch.planInputPartitions()
  -> CustomLineBatch.createReaderFactory()
  -> CustomLinePartitionReader.next()/get()
```

Соответствующие места:

- [`newScanBuilder():112-114`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L112-L114);
- [`build():149-151`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L149-L151);
- [`toBatch():174-176`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L174-L176);
- [`planInputPartitions():194-208`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L194-L208);
- [`createReaderFactory():211-213`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L211-L213);
- [`next():264-284`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L264-L284).

В логах видны реальный Spark job и одна партиция для одного файла:

```text
INFO SparkContext: Starting job: show at Lab4App.java:36
INFO DAGScheduler: Got job 0 (show at Lab4App.java:36) with 1 output partitions
INFO Executor: Running task 0.0 in stage 0.0
INFO DAGScheduler: Job 0 finished
```

После этого выводится таблица со всеми 15 записями и семью колонками.

## 1.9. Шаг 6: filter pushdown с полным пропуском файла

Запрос создаётся в
[`Lab4App.java:38`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L38):

```java
Dataset<Row> noMatches = records.filter("amount > 2000");
```

Сам `filter()` ленив. Построение физического scan и числа партиций запускается при
`getNumPartitions()` в
[`Lab4App.java:40`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L39-L41).

В логе важно показать три блока.

Фильтр принят источником:

```text
Pushing operators to customline(...)
Pushed Filters: GreaterThan(amount,2000.0)
```

Spark оставляет фильтр для проверки строк:

```text
Post-Scan Filters: (amount#5 > 2000.0)
```

Результат планирования:

```text
Filter: amount > 2000
Partitions after pruning: 0
```

Почему файл пропущен:

- в заголовке `stats.amount.max=1299.9`;
- условие `amount > 2000` не может быть истинным ни для одной записи;
- `mayMatch()` сравнивает максимум с константой фильтра в
  [`CustomLineDataSource.java:333-335`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L333-L335);
- `planInputPartitions()` не добавляет файл в список партиций.

Последующий `noMatches.show()` выводит пустую таблицу. Поскольку партиций нет,
для чтения данных не требуется запускать task на файл.

Что сказать на защите: источник не доказывает, что строки соответствуют фильтру;
он доказывает противоположное — что файл заведомо не содержит подходящих строк.
Поэтому такой пропуск безопасен.

## 1.10. Шаг 7: диапазоны пересекаются, файл читается

Запрос находится в
[`Lab4App.java:43`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L43-L46):

```java
Dataset<Row> matchingOrders =
        records.filter("orderId >= 1010 AND quantity >= 2");
```

Ожидаемые логи pushdown:

```text
Pushed Filters: GreaterThanOrEqual(orderId,1010), GreaterThanOrEqual(quantity,2)
Post-Scan Filters: (orderId#0L >= 1010),(quantity#4 >= 2)
```

Результат pruning:

```text
Filter: orderId >= 1010 AND quantity >= 2
Partitions after pruning: 1
```

Почему файл нельзя пропустить:

- `orderId.max=1015`, поэтому значения `>= 1010` возможны;
- `quantity.max=3`, поэтому значения `>= 2` возможны;
- статистики говорят лишь о возможности совпадения, но не определяют конкретные строки.

Файл читается, после чего Spark повторно применяет оба фильтра к записям. В логе
появляется job из `matchingOrders.show()`:

```text
INFO SparkContext: Starting job: show at Lab4App.java:46
INFO DAGScheduler: Got job 1 ... with 1 output partitions
```

Итоговая таблица содержит три записи:

```text
1010  Jack  Webcam      quantity=2
1012  Leo   SSD 1TB     quantity=2
1013  Mia   Desk lamp   quantity=3
```

Этот шаг демонстрирует разницу между **file pruning** на источнике и окончательной
**row-level filtering** в Spark.

## 1.11. Завершение

`SparkSession` закрывается в `finally`:
[`Lab4App.java:47-49`](src/main/java/ru/sparklabs/lab4/Lab4App.java#L47-L49).

Ожидаемые завершающие логи:

```text
INFO SparkContext: SparkContext is stopping with exitCode 0
INFO SparkContext: Successfully stopped SparkContext
```

## 1.12. Короткий порядок защиты

Если времени мало, достаточно:

1. Показать заголовок `.slf` и объяснить схему, метаданные и `min/max`.
2. Показать `spark.read().format("customline")` в `Lab4App`.
3. Показать вывод `printSchema()` и 15 записей.
4. Для `amount > 2000` показать `Pushed Filters` и `Partitions after pruning: 0`.
5. Для составного фильтра показать `Post-Scan Filters`, одну партицию и три записи.
6. Открыть `mayMatch()` и `planInputPartitions()` как основное место оптимизации.

---

# 2. Что и как реализовано

## 2.1. Структура решения

Вся работа находится в пакете `ru.sparklabs.lab4` и разделена на четыре Java-файла:

| Файл | Ответственность |
|---|---|
| [`CustomLineFormat.java`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java) | Спецификация формата, схема, метаданные, сериализация и разбор записей |
| [`CustomLineWriter.java`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java) | Standalone writer, пример данных, вычисление статистики |
| [`CustomLineDataSource.java`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java) | Spark DataSource V2, batch scan, pushdown, партиции и readers |
| [`Lab4App.java`](src/main/java/ru/sparklabs/lab4/Lab4App.java) | Сквозной пример записи, чтения и фильтрации |

Регистрация короткого имени источника находится в
[`META-INF/services/org.apache.spark.sql.sources.DataSourceRegister`](src/main/resources/META-INF/services/org.apache.spark.sql.sources.DataSourceRegister).

## 2.2. Спецификация формата

Версия и расширение задаются константами:
[`CustomLineFormat.java:17-18`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L17-L18).

Структура файла:

```text
SPARKLABS-LINE-2
@key=value
...другие metadata...
columnName:type	columnName:type	...
value	value	...
...одна запись на строку...
```

Поддерживаемые типы перечислены в `ColumnType`:
[`CustomLineFormat.java:23-44`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L23-L44).

Это `long`, `string`, `int`, `double`, `boolean`. Метод `fromHeaderName()` преобразует
текстовое имя типа обратно в enum и отклоняет неизвестные типы.

`Column` хранит имя и тип колонки:
[`CustomLineFormat.java:46-47`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L46-L47).

`Schema` хранит упорядоченный список колонок:
[`CustomLineFormat.java:49-97`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L49-L97).

При создании схемы проверяются:

- наличие хотя бы одной колонки;
- обязательные имя и тип;
- уникальность имён;
- отсутствие зарезервированных символов в имени.

`Schema.fromHeader()` разбирает определения через табуляцию и отделяет имя от типа
двоеточием: [`CustomLineFormat.java:65-78`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L65-L78).
Обратная операция реализована в `toHeader()`:
[`CustomLineFormat.java:80-86`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L80-L86).

## 2.3. Пользовательские метаданные

`Header` объединяет схему и `Map<String, String>`:
[`CustomLineFormat.java:99-118`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L99-L118).

Порядок metadata сохраняется через `LinkedHashMap`, а итоговая map становится
неизменяемой. Ключи и значения проверяются, чтобы их нельзя было случайно разделить
на несколько физических строк заголовка.

`readHeader()` реализует последовательное чтение:
[`CustomLineFormat.java:120-146`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L120-L146).

1. Проверяет magic/version.
2. Читает произвольное число строк `@key=value`.
3. Отклоняет повторяющиеся ключи.
4. Первую строку без `@` считает схемой.
5. Возвращает `Header`; reader остаётся positioned на первой записи данных.

## 2.4. Запись и разбор записей

`formatRecord()` проверяет количество значений, тип каждого значения, экранирует
поля и объединяет их табуляцией:
[`CustomLineFormat.java:148-157`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L148-L157).

`parseRecord()` выполняет обратную операцию:
[`CustomLineFormat.java:159-170`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L159-L170).

Преобразования Java-типов находятся в `formatValue()` и `parseValue()`:
[`CustomLineFormat.java:172-198`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L172-L198).
Boolean дополнительно проверяется, чтобы принимались только `true` и `false`:
[`CustomLineFormat.java:200-205`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L200-L205).

Экранирование `\`, табуляции, CR и LF позволяет строковым полям содержать эти символы,
не нарушая принцип «одна запись — одна физическая строка»:
[`escape()/unescape()`](src/main/java/ru/sparklabs/lab4/CustomLineFormat.java#L207-L248).

Текущая версия формата не поддерживает `null`.

## 2.5. Writer и статистики

Writer имеет два конструктора:

- со `Schema`, который создаёт заголовок без metadata;
- с полным `Header`, который позволяет передать произвольные metadata.

Оба варианта находятся в
[`CustomLineWriter.java:23-39`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L23-L39).

`writeRecord()` делегирует проверку и форматирование `CustomLineFormat`:
[`CustomLineWriter.java:41-44`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L41-L44).

Для demo writer заранее имеет массив записей, поэтому может рассчитать окончательные
статистики до записи заголовка. `addMinMax()` проходит по выбранной числовой колонке
и создаёт два metadata-ключа:
[`CustomLineWriter.java:95-110`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L95-L110).

Сравнение выполняется без перевода всех чисел в `double`: отдельно используются
`Long.compare`, `Integer.compare` и `Double.compare`:
[`CustomLineWriter.java:112-120`](src/main/java/ru/sparklabs/lab4/CustomLineWriter.java#L112-L120).

## 2.6. Регистрация и schema inference

`CustomLineDataSource` реализует `TableProvider` и `DataSourceRegister`:
[`CustomLineDataSource.java:52-57`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L52-L57).
Метод `shortName()` возвращает `customline`, а service-файл позволяет Spark найти
класс по этому имени.

`inferSchema()` получает обязательную опцию `path`, читает первый подходящий файл и
возвращает `StructType`:
[`CustomLineDataSource.java:60-66`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L60-L66).

`getTable()` создаёт `CustomLineTable` с прочитанным `Header` и Hadoop-конфигурацией:
[`CustomLineDataSource.java:69-75`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L69-L75).

`CustomLineTable`:

- возвращает схему и metadata как свойства таблицы;
- объявляет только `BATCH_READ`;
- создаёт `CustomLineScanBuilder`.

Реализация:
[`CustomLineDataSource.java:77-115`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L77-L115).

## 2.7. Приём фильтров от Spark

`CustomLineScanBuilder` реализует `SupportsPushDownFilters`:
[`CustomLineDataSource.java:117-152`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L117-L152).

`pushFilters()` выбирает поддерживаемые фильтры и сохраняет их в `pushedFilters`.
Поддерживаются только числовые `=`, `>`, `>=`, `<`, `<=` для `orderId`, `quantity`,
`amount`: [`isSupportedFilter()`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L305-L309).

Метод возвращает Spark исходный массив фильтров. Это означает, что Spark должен
оставить их как post-scan filters. Такое поведение необходимо, потому что диапазон
`min/max` используется только для пропуска файлов и не заменяет проверку каждой строки.

`build()` передаёт принятые фильтры в `CustomLineScan`, а `toBatch()` передаёт их в
`CustomLineBatch`:
[`CustomLineDataSource.java:154-177`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L154-L177).

## 2.8. Правила pruning по min/max

Основная логика находится в
[`mayMatch():311-346`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L311-L346).

Если статистики нет, файл читается. Если задано несколько фильтров, достаточно одного
доказанного несовпадения, чтобы пропустить файл.

| Фильтр для значения `v` | Файл может содержать совпадения |
|---|---|
| `column = v` | `min <= v` и `max >= v` |
| `column > v` | `max > v` |
| `column >= v` | `max >= v` |
| `column < v` | `min < v` |
| `column <= v` | `min <= v` |

Имя колонки и константа извлекаются из конкретного класса Spark `Filter`:
[`filterColumn()/filterValue()`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L348-L384).

Текстовые статистики преобразуются в `Long`, `Integer` или `Double` в
[`parseNumber()`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L386-L393).
Сравнение с учётом типа колонки выполняется в
[`compareNumbers()`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L395-L402).

## 2.9. Планирование партиций

`CustomLineBatch.planInputPartitions()` получает список файлов, читает заголовок
каждого файла и вызывает `mayMatch()`:
[`CustomLineDataSource.java:194-208`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L194-L208).

Для каждого непропущенного файла создаётся один `CustomLineInputPartition`, который
хранит путь к файлу:
[`CustomLineDataSource.java:216-217`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L216-L217).

Поэтому текущая оптимизация работает на уровне целого файла. Для одного файла возможны
только два результата: ноль партиций либо одна партиция. Для каталога каждый файл
проверяется независимо.

## 2.10. Чтение записей на исполнителе

`CustomLinePartitionReaderFactory` сериализует схему и Hadoop-конфигурацию, затем
создаёт reader для конкретной партиции:
[`CustomLineDataSource.java:219-238`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L219-L238).

При открытии `CustomLinePartitionReader`:

1. Открывает файл через Hadoop `FileSystem`.
2. Читает и пропускает заголовок.
3. Сверяет схему файла со схемой, выведенной при планировании.
4. Запоминает номер строки для понятных ошибок парсинга.

Код:
[`CustomLineDataSource.java:248-261`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L248-L261).

`next()` читает строки до конца файла, разбирает запись через `CustomLineFormat`,
преобразует Java `String` в Spark `UTF8String` и создаёт `GenericInternalRow`:
[`CustomLineDataSource.java:263-284`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L263-L284).

`get()` возвращает текущую строку, а `close()` закрывает reader:
[`CustomLineDataSource.java:286-302`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L286-L302).

## 2.11. Работа с путями и типами Spark

Чтение заголовка через Hadoop находится в
[`readLineHeader():414-421`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L414-L421).

`listDataFiles()` принимает отдельный файл или каталог. В каталоге выбираются только
файлы `.slf`, скрытые и служебные имена, начинающиеся с `.` или `_`, игнорируются:
[`CustomLineDataSource.java:423-448`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L423-L448).

Соответствие типов формата и Spark задаётся явно:
[`toSparkSchema():450-462`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L450-L462).

Hadoop-конфигурация берётся из активной `SparkSession`:
[`CustomLineDataSource.java:464-466`](src/main/java/ru/sparklabs/lab4/CustomLineDataSource.java#L464-L466).

## 2.12. Границы текущей реализации

- Реализован только batch read; streaming, запись через Spark и catalog не добавлялись.
- Pruning работает на уровне файла, а не отдельных блоков внутри файла.
- Pushdown поддерживает только три числовые колонки и пять простых операторов сравнения.
- `AND` обрабатывается как набор отдельных фильтров от Spark; сложные `OR` не принимаются
  источником и остаются Spark для обычного выполнения.
- Spark всегда повторно применяет принятые фильтры к прочитанным строкам.
- Формат самоописываемый и расширяемый metadata, но не претендует на преимущество над
  Parquet по сжатию или скорости аналитических запросов.
