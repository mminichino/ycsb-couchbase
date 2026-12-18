package com.codelry.util.ycsb.couchbase;

import org.junit.jupiter.api.Test;

/**
 * Covered-index record store smoke test for workload E against a Couchbase Server Testcontainer.
 * The covering index is created by {@link CouchbaseTestSetup} during the load phase.
 */
class TestCoveredClusterWorkloadE extends AbstractServerPerTestTestcontainerTest {

  @Test
  void runWorkloadEWithCoveredRecordStore() {
    SqlClusterWorkloadSupport.runWorkload("e", "covered");
  }
}
