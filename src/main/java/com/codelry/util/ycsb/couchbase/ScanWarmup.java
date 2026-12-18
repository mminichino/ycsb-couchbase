package com.codelry.util.ycsb.couchbase;

import static com.couchbase.client.java.query.QueryOptions.queryOptions;

import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.query.QueryScanConsistency;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Pre-run warmup for N1QL-backed scans.
 *
 * <p>Runs the scan statement once with {@code REQUEST_PLUS}, which blocks until the index has
 * applied every mutation made before the request (i.e. the load phase), and leaves the statement
 * prepared for the timed run. Best effort: a failure is logged and the run proceeds.
 */
final class ScanWarmup {
  private static final Logger LOGGER = LoggerFactory.getLogger(ScanWarmup.class);

  private ScanWarmup() {
  }

  static void catchUpAndPrepare(Cluster cluster, String statement, Duration timeout) {
    long start = System.nanoTime();
    try {
      cluster.query(statement, queryOptions()
          .adhoc(false)
          .readonly(true)
          .metrics(false)
          .scanConsistency(QueryScanConsistency.REQUEST_PLUS)
          .timeout(timeout)
          .parameters(JsonArray.from("", 1)));
      LOGGER.info("Scan warmup complete: index caught up and statement prepared in {} ms",
          Duration.ofNanos(System.nanoTime() - start).toMillis());
    } catch (Throwable t) {
      LOGGER.warn("Scan warmup failed after {} ms; the run will start without index catch-up: {}",
          Duration.ofNanos(System.nanoTime() - start).toMillis(), t.getMessage(), t);
    }
  }
}
