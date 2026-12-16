package dev.fraud.stream;

import static dev.fraud.stream.Records.*;

import com.google.protobuf.Descriptors.FieldDescriptor;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;

public final class Journal {
  public static final Map<String, String> KEYS =
      Map.of("customer", "customer_id", "method", "payment_method_fingerprint");
  public static final Map<String, String> TABLES =
      Map.of("customer", "feat_customer_stream", "method", "feat_payment_method_stream");
  // NOTE: the backfill prunes earlier runs while the live run appends. Those appends never match
  // the prune predicate, so snapshot isolation is safe and serializable would reject the prune.
  static final String DELETE_ISOLATION = "write.delete.isolation-level";
  static final String SNAPSHOT_ISOLATION = "snapshot";

  private Journal() {}

  public static Map<String, String> catalog(Map<String, String> env) {
    Map<String, String> props = new HashMap<>();
    props.put("uri", env.get("ICEBERG_REST_URI"));
    if (env.containsKey("ICEBERG_WAREHOUSE")) props.put("warehouse", env.get("ICEBERG_WAREHOUSE"));
    props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
    if (env.containsKey("ICEBERG_CLIENT_ID")) {
      props.put("rest.auth.type", "oauth2");
      props.put(
          "credential", env.get("ICEBERG_CLIENT_ID") + ":" + env.get("ICEBERG_CLIENT_SECRET"));
      props.put("oauth2-server-uri", env.get("ICEBERG_OAUTH2_URI"));
      props.put("scope", "PRINCIPAL_ROLE:ALL");
    }
    props.put("s3.endpoint", env.get("S3_ENDPOINT"));
    props.put("s3.path-style-access", env.getOrDefault("S3_PATH_STYLE", "true"));
    props.put("client.region", env.getOrDefault("AWS_REGION", "us-east-1"));
    return props;
  }

  public static CatalogLoader loader(Map<String, String> props) {
    return CatalogLoader.rest("lakehouse", new Configuration(), props);
  }

  public static TableLoader table(CatalogLoader catalog, String namespace, String name) {
    return TableLoader.fromCatalog(catalog, TableIdentifier.of(namespace, name));
  }

  public static Schema schema(String view) {
    List<NestedField> columns = new ArrayList<>();
    int id = 1;
    columns.add(NestedField.required(id++, "integration_id", Types.StringType.get()));
    columns.add(NestedField.required(id++, KEYS.get(view), Types.StringType.get()));
    columns.add(NestedField.required(id++, "event_timestamp", Types.TimestampType.withZone()));
    columns.add(NestedField.required(id++, "revision", Types.LongType.get()));
    columns.add(NestedField.required(id++, "run_id", Types.StringType.get()));
    columns.add(NestedField.required(id++, "definition_sha256", Types.StringType.get()));
    for (String window : Contract.WINDOW_NAMES)
      columns.add(NestedField.required(id++, "coverage_" + window, Types.StringType.get()));
    for (FieldDescriptor field : Wire.fields(view))
      columns.add(
          NestedField.optional(
              id++,
              field.getName(),
              field.getJavaType() == FieldDescriptor.JavaType.DOUBLE
                  ? Types.DoubleType.get()
                  : Types.LongType.get()));
    return new Schema(columns);
  }

  public static void ensure(Catalog catalog) {
    Namespace gold = Namespace.of("gold");
    if (catalog instanceof SupportsNamespaces namespaces && !namespaces.namespaceExists(gold))
      try {
        namespaces.createNamespace(gold);
      } catch (AlreadyExistsException ignored) {
      }
    for (String view : TABLES.keySet()) {
      TableIdentifier identifier = TableIdentifier.of(gold, TABLES.get(view));
      if (!catalog.tableExists(identifier)) {
        Schema schema = schema(view);
        try {
          catalog.createTable(
              identifier,
              schema,
              PartitionSpec.builderFor(schema).day("event_timestamp").build(),
              Map.of("write.distribution-mode", "none", "format-version", "2"));
        } catch (AlreadyExistsException ignored) {
        }
      }
      Table table = catalog.loadTable(identifier);
      if (!SNAPSHOT_ISOLATION.equals(table.properties().get(DELETE_ISOLATION)))
        table.updateProperties().set(DELETE_ISOLATION, SNAPSHOT_ISOLATION).commit();
    }
  }

  public static class Rows implements MapFunction<Snapshot, RowData> {
    private final String run;

    public Rows(String run) {
      this.run = run;
    }

    @Override
    public RowData map(Snapshot snapshot) {
      List<FieldDescriptor> fields = Wire.fields(snapshot.view);
      int windows = Contract.WINDOW_NAMES.length;
      GenericRowData row = new GenericRowData(6 + windows + fields.size());
      row.setField(0, StringData.fromString(snapshot.integration));
      row.setField(1, StringData.fromString(snapshot.entity));
      row.setField(
          2,
          TimestampData.fromEpochMillis(
              Math.floorDiv(snapshot.anchor, 1000),
              (int) Math.floorMod(snapshot.anchor, 1000) * 1000));
      row.setField(3, snapshot.revision);
      row.setField(4, StringData.fromString(run));
      row.setField(5, StringData.fromString(Contract.SHA256));
      for (int i = 0; i < windows; i++)
        row.setField(6 + i, StringData.fromString(snapshot.coverage[i]));
      for (int i = 0; i < fields.size(); i++) {
        Double value = snapshot.values[i];
        row.setField(
            6 + windows + i,
            value == null
                ? null
                : fields.get(i).getJavaType() == FieldDescriptor.JavaType.DOUBLE
                    ? (Object) value
                    : (Object) value.longValue());
      }
      return row;
    }
  }
}
