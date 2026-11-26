/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.datasketches.partitions;

import static org.apache.datasketches.partitions.BoundsRule.INCLUDE_BOTH;
import static org.apache.datasketches.partitions.BoundsRule.INCLUDE_LOWER;
import static org.apache.datasketches.partitions.BoundsRule.INCLUDE_NEITHER;
import static org.apache.datasketches.partitions.BoundsRule.INCLUDE_UPPER;
import static org.apache.datasketches.quantilescommon.LongsAsOrderableStrings.digits;
import static org.apache.datasketches.quantilescommon.LongsAsOrderableStrings.getString;
import static org.apache.datasketches.quantilescommon.QuantileSearchCriteria.EXCLUSIVE;
import static org.apache.datasketches.quantilescommon.QuantileSearchCriteria.INCLUSIVE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.apache.datasketches.common.ArrayOfStringsSerDe;
import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.kll.KllItemsSketch;
import org.apache.datasketches.partitions.Partitioner.PartitionBoundsRow;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link Partitioner}.
 *
 * <p>The Partitioner asks its data source for sub-ranges through the {@link SketchFillRequest}
 * callback. Instead of a real (large) data source these tests use {@link FakeFillRequest},
 * a fake: a small in-memory data set that also records every request it receives.</p>
 */
public class PartitionerTest {

  private static final int K = 1 << 15; // larger than any N used here, so the sketches are exact

  /**
   * Fake data source: holds the items 1..n in memory (as orderable strings) and answers each
   * request with an exact sketch of the items in the requested range. Every request is recorded,
   * so the tests can check how the Partitioner used the callback.
   */
  static final class FakeFillRequest implements SketchFillRequest<String, KllItemsSketch<String>> {
    final List<String> items = new ArrayList<>();
    final List<BoundsRule> requestedRules = new ArrayList<>();

    FakeFillRequest(final long n) {
      final int numDigits = digits(n);
      for (long i = 1; i <= n; i++) { items.add(getString(i, numDigits)); }
    }

    KllItemsSketch<String> fullSketch() {
      return getRange(items.get(0), items.get(items.size() - 1), INCLUDE_BOTH, false);
    }

    @Override
    public KllItemsSketch<String> getRange(final String lower, final String upper, final BoundsRule rule) {
      return getRange(lower, upper, rule, true);
    }

    private KllItemsSketch<String> getRange(final String lower, final String upper, final BoundsRule rule,
        final boolean record) {
      if (record) { requestedRules.add(rule); }
      final KllItemsSketch<String> sk =
          KllItemsSketch.newHeapInstance(K, Comparator.naturalOrder(), new ArrayOfStringsSerDe());
      for (final String item : items) {
        final int lo = item.compareTo(lower);
        final int hi = item.compareTo(upper);
        final boolean inRange;
        switch (rule) {
          case INCLUDE_BOTH:  inRange = lo >= 0 && hi <= 0; break;
          case INCLUDE_UPPER: inRange = lo > 0 && hi <= 0; break;
          case INCLUDE_LOWER: inRange = lo >= 0 && hi < 0; break;
          default:            inRange = lo > 0 && hi < 0; break; // INCLUDE_NEITHER
        }
        if (inRange) { sk.update(item); }
      }
      return sk;
    }
  }

  private static long sumOfItems(final List<PartitionBoundsRow<String>> rows) {
    long sum = 0;
    for (final PartitionBoundsRow<String> row : rows) { sum += row.approxNumDeltaItems; }
    return sum;
  }

  @Test(expectedExceptions = SketchesArgumentException.class)
  public void partitionOfEmptySketchThrows() {
    final FakeFillRequest fake = new FakeFillRequest(10);
    final KllItemsSketch<String> empty =
        KllItemsSketch.newHeapInstance(K, Comparator.naturalOrder(), new ArrayOfStringsSerDe());
    new Partitioner<>(5, 10, fake).partition(empty);
  }

  @Test
  public void singleLevelDoesNotCallDataSource() {
    // 1000 items, partitions of 100, up to 20 parts per sketch -> one level is enough
    final FakeFillRequest fake = new FakeFillRequest(1000);
    final Partitioner<String, KllItemsSketch<String>> partitioner = new Partitioner<>(100, 20, fake);
    final List<PartitionBoundsRow<String>> rows = partitioner.partition(fake.fullSketch());

    assertEquals(rows.size(), 10);
    assertEquals(fake.requestedRules.size(), 0); // the top-level sketch was enough
    assertEquals(sumOfItems(rows), 1000);
    // the first partition starts at the minimum item and includes both bounds
    assertEquals(rows.get(0).lowerBound, fake.items.get(0));
    assertEquals(rows.get(0).rule, INCLUDE_BOTH);
    // the partitions are contiguous: each one starts where the previous one ended
    for (int i = 1; i < rows.size(); i++) {
      assertEquals(rows.get(i).lowerBound, rows.get(i - 1).upperBound);
      assertEquals(rows.get(i).rule, INCLUDE_UPPER);
    }
    assertEquals(rows.get(rows.size() - 1).upperBound, fake.items.get(999));
  }

  @Test
  public void twoLevelsRequestEachTopPartitionFromDataSource() {
    // 10000 items, partitions of 100, at most 10 parts per sketch -> 2 levels of 10 x 10
    final FakeFillRequest fake = new FakeFillRequest(10_000);
    final Partitioner<String, KllItemsSketch<String>> partitioner = new Partitioner<>(100, 10, fake);
    final List<PartitionBoundsRow<String>> rows = partitioner.partition(fake.fullSketch());

    assertEquals(fake.requestedRules.size(), 10); // one callback per top-level partition
    assertEquals(fake.requestedRules.get(0), INCLUDE_BOTH);
    for (int i = 1; i < fake.requestedRules.size(); i++) {
      assertEquals(fake.requestedRules.get(i), INCLUDE_UPPER);
    }
    assertEquals(rows.size(), 100);
    assertEquals(sumOfItems(rows), 10_000); // no item lost or counted twice
    // the hierarchy is visible in the partition ids, e.g. "1.3,2.7"
    for (final PartitionBoundsRow<String> row : rows) {
      assertTrue(row.levelPartId.startsWith("1."), row.levelPartId);
      assertTrue(row.levelPartId.contains(",2."), row.levelPartId);
    }
  }

  @Test
  public void exclusiveCriteriaUsesLowerBoundRules() {
    final FakeFillRequest fake = new FakeFillRequest(1000);
    final Partitioner<String, KllItemsSketch<String>> partitioner =
        new Partitioner<>(100, 20, fake, EXCLUSIVE);
    final List<PartitionBoundsRow<String>> rows = partitioner.partition(fake.fullSketch());

    assertEquals(sumOfItems(rows), 1000);
    final PartitionBoundsRow<String> last = rows.get(rows.size() - 1);
    assertEquals(last.upperBound, fake.items.get(999)); // the last partition ends at the maximum item
    assertEquals(last.rule, INCLUDE_BOTH);
    for (int i = 0; i < rows.size() - 1; i++) {
      final BoundsRule rule = rows.get(i).rule;
      assertTrue(rule == INCLUDE_LOWER || rule == INCLUDE_NEITHER, rule.toString());
    }
  }

  @Test
  public void inclusiveIsTheDefaultCriteria() {
    final FakeFillRequest fake = new FakeFillRequest(1000);
    final List<PartitionBoundsRow<String>> byDefault = new Partitioner<>(100, 20, fake).partition(fake.fullSketch());
    final List<PartitionBoundsRow<String>> inclusive =
        new Partitioner<>(100, 20, fake, INCLUSIVE).partition(fake.fullSketch());
    assertEquals(byDefault.size(), inclusive.size());
    for (int i = 0; i < byDefault.size(); i++) {
      assertEquals(byDefault.get(i).lowerBound, inclusive.get(i).lowerBound);
      assertEquals(byDefault.get(i).upperBound, inclusive.get(i).upperBound);
      assertEquals(byDefault.get(i).rule, inclusive.get(i).rule);
    }
  }

}
