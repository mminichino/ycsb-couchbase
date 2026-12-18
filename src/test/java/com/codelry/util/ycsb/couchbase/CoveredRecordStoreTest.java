package com.codelry.util.ycsb.couchbase;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * Statement generation for {@link CoveredRecordStore}; no cluster required.
 */
class CoveredRecordStoreTest {

  private static CoveredRecordStore store(int fieldCount, String prefix) {
    return new CoveredRecordStore(null, null, "b.s.c", "unused", fieldCount, prefix,
        Duration.ZERO, com.couchbase.client.core.msg.kv.DurabilityLevel.NONE);
  }

  @Test
  void allFieldsQueryProjectsEveryField() {
    assertEquals("SELECT t.`field0`, t.`field1`, t.`field2` FROM b.s.c AS t "
            + "WHERE META(t).id >= $1 ORDER BY META(t).id LIMIT $2;",
        store(3, "field").queryFor(null));
  }

  @Test
  void projectedQueryIsSortedAndCached() {
    CoveredRecordStore s = store(10, "field");
    String q = s.queryFor(Set.of("field7", "field2"));
    assertEquals("SELECT t.`field2`, t.`field7` FROM b.s.c AS t "
        + "WHERE META(t).id >= $1 ORDER BY META(t).id LIMIT $2;", q);
    assertSame(q, s.queryFor(Set.of("field2", "field7")));
  }

  @Test
  void emptyFieldSetMeansAllFields() {
    CoveredRecordStore s = store(2, "f");
    assertSame(s.queryFor(null), s.queryFor(Set.of()));
  }

  @Test
  void coveringIndexKeysLeadWithMetaId() {
    Properties p = new Properties();
    p.setProperty("fieldcount", "3");
    assertEquals(List.of("META().id", "`field0`", "`field1`", "`field2`"),
        CouchbaseTestSetup.coveringIndexKeys(p));
  }
}
