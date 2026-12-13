import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.Base64;
import java.util.Set;
import org.apache.spark.SparkThrowable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.HiveResult;
import org.apache.spark.sql.types.StructField;

// Exercise the CLI protocol from the JVM against Spark's Apache golden suite.
public final class ApacheProbe {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> SCALARS =
        Set.of("string", "boolean", "int", "tinyint", "bigint", "smallint", "void");

    private static String typeName(String type) {
        return switch (type) {
            case "int" -> "integer";
            case "bigint" -> "long";
            case "tinyint" -> "byte";
            case "smallint" -> "short";
            default -> type;
        };
    }

    private static String timestamp(String text) {
        int point = text.indexOf('.');
        return point < 0 ? text : text + "0".repeat(6 - (text.length() - point - 1));
    }

    private static void collectRows(Dataset<Row> frame, ArrayNode rows) {
        for (Row row : frame.collectAsList()) {
            ArrayNode cells = rows.addArray();
            for (int i = 0; i < row.size(); i++) {
                Object value = row.get(i);
                if (value == null) {
                    cells.addNull();
                } else if (value instanceof byte[] bytes) {
                    cells.add(Base64.getEncoder().encodeToString(bytes));
                } else if (value instanceof Instant instant) {
                    cells.add(instant.toString().replace('T', ' ').replace("Z", ""));
                } else if (value instanceof scala.collection.Seq<?> items) {
                    ArrayNode array = JSON.createArrayNode();
                    var it = items.iterator();
                    while (it.hasNext()) {
                        Object item = it.next();
                        if (item == null) array.addNull();
                        else array.add(item.toString().replace('T', ' ').replace("Z", ""));
                    }
                    cells.add(array.toString());
                } else {
                    cells.add(value.toString());
                }
            }
        }
    }

    private static void renderRows(Dataset<Row> frame, StructField[] fields, ArrayNode rows) {
        var lines = HiveResult.hiveResultString(frame.queryExecution().executedPlan()).iterator();
        while (lines.hasNext()) {
            String[] parts = lines.next().split("\t", -1);
            if (parts.length != fields.length) {
                throw new IllegalStateException("Ambiguous golden column boundaries");
            }
            ArrayNode cells = rows.addArray();
            for (int i = 0; i < parts.length; i++) {
                if (parts[i].equals("NULL")) cells.addNull();
                else if (fields[i].dataType().simpleString().equals("timestamp")) {
                    cells.add(timestamp(parts[i]));
                } else cells.add(parts[i]);
            }
        }
    }

    private static void evaluate(SparkSession session, String sql, ObjectNode answer) {
        try {
            Dataset<Row> frame = session.sql(sql);
            StructField[] fields = frame.schema().fields();
            ArrayNode schema = JSON.createArrayNode();
            ArrayNode rows = JSON.createArrayNode();
            boolean binaryOrTimes = false, hasString = false, scalar = true;
            for (StructField field : fields) {
                String type = field.dataType().simpleString();
                schema.addObject().put("name", field.name()).put("type", typeName(type));
                binaryOrTimes |= type.equals("binary") || type.equals("array<timestamp>");
                hasString |= type.equals("string");
                scalar &= SCALARS.contains(type) || type.startsWith("decimal(");
            }
            // The text renderer loses binary bytes and conflates "NULL" with SQL null.
            if (binaryOrTimes || (hasString && scalar)) collectRows(frame, rows);
            else renderRows(frame, fields, rows);

            ObjectNode result = answer.putObject("result");
            result.set("schema", schema);
            result.set("rows", rows);
        } catch (Exception error) {
            for (Throwable t = error; t != null; t = t.getCause()) {
                if (t instanceof SparkThrowable sqlError && sqlError.getCondition() != null) {
                    answer.put("error", sqlError.getCondition());
                    return;
                }
                if (t instanceof ArithmeticException) {
                    answer.put("error", t.getClass().getName());
                    return;
                }
            }
            answer.put("runner_error", error.toString());
        }
    }

    public static void main(String[] args) throws Exception {
        JsonNode request = JSON.readTree(System.in);
        if (!request.path("suite").asText().equals("apache")) {
            throw new IllegalArgumentException("ApacheProbe only accepts the apache suite");
        }
        ArrayNode answers = JSON.createArrayNode();
        try (SparkSession spark = SparkSession.builder().master("local[2]").appName("ApacheProbe")
            .config("spark.ui.enabled", false)
            .config("spark.ui.showConsoleProgress", false)
            .config("spark.sql.shuffle.partitions", 4)
            .config("spark.sql.timeType.enabled", true)
            .config("spark.sql.planChangeValidation", request.path("spark_version").asText().equals("4.3.0"))
            .config("spark.sql.datetime.java8API.enabled", true)
            .config("spark.sql.optimizer.excludedRules",
                    "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation")
            .config("spark.sql.session.timeZone", request.get("timezone").asText())
            .getOrCreate()) {
            spark.sparkContext().setLogLevel("FATAL");
            if (!spark.version().equals(request.get("spark_version").asText())) {
                throw new IllegalStateException("Unexpected Spark version " + spark.version());
            }
            SparkSession session = spark;
            JsonNode previousViews = null;
            boolean previousAnsi = false;
            for (JsonNode query : request.get("cases")) {
                JsonNode views = query.path("views");
                boolean ansi = query.get("ansi").asBoolean();
                if (!views.equals(previousViews) || ansi != previousAnsi) {
                    session = spark.newSession();
                    session.conf().set("spark.sql.ansi.enabled", ansi);
                    for (JsonNode view : views) {
                        session.sql(view.get("sql").asText())
                            .createOrReplaceTempView(view.get("name").asText());
                    }
                    previousViews = views;
                    previousAnsi = ansi;
                }
                ObjectNode answer = answers.addObject().put("id", query.get("id").asText())
                    .put("ansi", ansi);
                evaluate(session, query.get("sql").asText(), answer);
            }
        }
        JSON.writeValue(System.out, answers);
    }
}
