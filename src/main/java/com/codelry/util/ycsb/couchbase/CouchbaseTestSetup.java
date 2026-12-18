package com.codelry.util.ycsb.couchbase;

import com.codelry.util.ycsb.TestSetup;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static com.codelry.util.ycsb.couchbase.RetryLogic.retryVoid;

import com.codelry.util.cbdb3.CouchbaseConnect;
import com.codelry.util.cbdb3.CouchbaseConfig;

import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Prepare Cluster for Testing.
 */
public class CouchbaseTestSetup extends TestSetup {
  static final Logger LOGGER = LoggerFactory.getLogger(CouchbaseTestSetup.class);

  @Override
  public void testSetup(Properties properties) {
    String indexName = "idx_meta_id";

    CouchbaseConnect db = CouchbaseConnect.getInstance();
    CouchbaseConfig config = new CouchbaseConfig().fromProperties(properties);
    db.connect(config);

    try {
      LOGGER.info("Creating bucket {} ({}) on cluster:[{}]", db.getBucketName(), config.getBucketStorage().toString(), db.hostValue());
      retryVoid(db::createBucket);
      LOGGER.info("Creating scope {}", db.getScopeName());
      retryVoid(db::createScope);
      LOGGER.info("Creating collection {}", db.getCollectionName());
      retryVoid(db::createCollection);
      retryVoid(db::waitUntilCollectionQueryReady);
      LOGGER.info("Creating index {} on {}", indexName, db.getCollectionName());
      retryVoid(() -> db.createSecondaryIndex(indexName, List.of("META().id")));
      if ("covered".equalsIgnoreCase(
          properties.getProperty(CouchbaseClientBinding.COUCHBASE_RECORDSTORE, "json").trim())) {
        List<String> coverKeys = coveringIndexKeys(properties);
        LOGGER.info("Creating covering index {} on {} ({} keys)", COVER_INDEX_NAME,
            db.getCollectionName(), coverKeys.size());
        retryVoid(() -> db.createSecondaryIndex(COVER_INDEX_NAME, coverKeys));
      }
      db.disconnect();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  static final String COVER_INDEX_NAME = "idx_ycsb_cover";

  /**
   * Index keys for {@link CoveredRecordStore}: {@code META().id} first, then one key per field.
   */
  static List<String> coveringIndexKeys(Properties properties) {
    int fieldCount = Integer.parseInt(
        properties.getProperty(CouchbaseClientBinding.FIELD_COUNT, "10").trim());
    String prefix = properties.getProperty(CouchbaseClientBinding.FIELD_NAME_PREFIX, "field");
    List<String> keys = new ArrayList<>(fieldCount + 1);
    keys.add("META().id");
    for (int i = 0; i < fieldCount; i++) {
      keys.add("`" + (prefix + i).replace("`", "``") + "`");
    }
    return keys;
  }
}
