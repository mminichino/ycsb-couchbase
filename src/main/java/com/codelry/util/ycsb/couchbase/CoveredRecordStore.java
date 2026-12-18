package com.codelry.util.ycsb.couchbase;

import static com.couchbase.client.java.query.QueryOptions.queryOptions;

import com.codelry.util.ycsb.ByteIterator;
import com.codelry.util.ycsb.Status;
import com.couchbase.client.core.msg.kv.DurabilityLevel;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.json.JsonArray;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.Vector;
import java.util.concurrent.ConcurrentHashMap;

/**
 * JSON record store whose scan is served entirely from a covering GSI index.
 *
 * <p>KV operations are identical to {@link JsonRecordStore}. Scans project the record fields
 * directly in SQL++ so the plan is index → query → client with no document fetch.
 *
 * <p>The covering index must be created before the run (the binding never issues DDL), e.g.:
 * <pre>
 * CREATE INDEX ix_ycsb_cover ON bucket.scope.collection(META().id, field0, ..., field9);
 * </pre>
 * {@code META().id} must be the leading key so the range, order, and limit are pushed down.
 * Do not partition the index; a range scan on a hash-partitioned index fans out to every partition.
 */
public class CoveredRecordStore implements RecordStore {
  private static final Logger LOGGER = LoggerFactory.getLogger(CoveredRecordStore.class);

  private final Cluster cluster;
  private final String keySpace;
  private final List<String> allFields;
  private final String allFieldsQuery;
  private final Map<Set<String>, String> projectedQueries = new ConcurrentHashMap<>();
  private final JsonRecordStore kvStore;
  private final Duration warmupTimeout;

  public CoveredRecordStore(Cluster cluster, Collection collection, String keySpace, String kvScanQuery,
                            int fieldCount, String fieldPrefix, Duration ttl, DurabilityLevel durability) {
    this(cluster, collection, keySpace, kvScanQuery, fieldCount, fieldPrefix, ttl, durability,
        CouchbaseClientBinding.DEFAULT_WARMUP_TIMEOUT);
  }

  public CoveredRecordStore(Cluster cluster, Collection collection, String keySpace, String kvScanQuery,
                            int fieldCount, String fieldPrefix, Duration ttl, DurabilityLevel durability,
                            Duration warmupTimeout) {
    this.cluster = cluster;
    this.keySpace = keySpace;
    this.warmupTimeout = warmupTimeout;
    this.kvStore = new JsonRecordStore(cluster, collection, kvScanQuery, ttl, durability);
    this.allFields = new ArrayList<>(fieldCount);
    for (int i = 0; i < fieldCount; i++) {
      allFields.add(fieldPrefix + i);
    }
    this.allFieldsQuery = buildQuery(allFields);
  }

  private String buildQuery(Iterable<String> fields) {
    StringBuilder sb = new StringBuilder("SELECT ");
    boolean first = true;
    for (String f : fields) {
      if (!first) {
        sb.append(", ");
      }
      sb.append("t.`").append(f.replace("`", "``")).append('`');
      first = false;
    }
    sb.append(" FROM ").append(keySpace)
        .append(" AS t WHERE META(t).id >= $1 ORDER BY META(t).id LIMIT $2;");
    return sb.toString();
  }

  String queryFor(Set<String> fields) {
    if (fields == null || fields.isEmpty()) {
      return allFieldsQuery;
    }
    return projectedQueries.computeIfAbsent(Set.copyOf(fields), f -> buildQuery(new TreeSet<>(f)));
  }

  @Override
  public void disconnect() {
    kvStore.disconnect();
  }

  /**
   * Waits for the covering index to catch up with the load phase and prepares the all-fields
   * scan statement. Projected variants (readallfields=false) are still prepared on first use.
   */
  @Override
  public void warmup() {
    ScanWarmup.catchUpAndPrepare(cluster, allFieldsQuery, warmupTimeout);
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
    return kvStore.read(table, key, fields, result);
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values) {
    return kvStore.update(table, key, values);
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    return kvStore.insert(table, key, values);
  }

  @Override
  public Status delete(String table, String key) {
    return kvStore.delete(table, key);
  }

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
                     Vector<HashMap<String, ByteIterator>> result) {
    try {
      List<byte[]> rows = cluster.reactive().query(queryFor(fields), queryOptions()
              .adhoc(false)
              .readonly(true)
              .metrics(false)
              .parameters(JsonArray.from(startkey, recordcount)))
          .flatMapMany(reactiveQueryResult -> reactiveQueryResult.rowsAs(byte[].class))
          .collectList()
          .block();
      if (rows == null || rows.isEmpty()) {
        return Status.NOT_FOUND;
      }
      result.ensureCapacity(rows.size());
      for (byte[] row : rows) {
        result.add(MapTranscoder.decodeRecord(row));
      }
      return Status.OK;
    } catch (Throwable t) {
      LOGGER.error("scan transaction exception: {}", t.getMessage(), t);
      return Status.ERROR;
    }
  }
}
