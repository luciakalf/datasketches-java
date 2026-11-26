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

package org.apache.datasketches.count;

import java.lang.management.*;
import java.util.*;

public class CountMinSketchBenchmark {
  public static void main(String[] a) {
    com.sun.management.ThreadMXBean mx = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
    long tid = Thread.currentThread().getId();
    int n = 5_000_000;
    long[] items = new long[n]; Random r = new Random(7); for (int i = 0; i < n; i++) items[i] = r.nextInt(1_000_000);
    long sink = 0;
    for (int round = 0; round < 8; round++) {
      CountMinSketch s = new CountMinSketch((byte) 5, 2048, 9001);
      long b0 = mx.getThreadAllocatedBytes(tid); long t0 = System.nanoTime();
      for (int i = 0; i < n; i++) s.update(items[i], 1);
      long t1 = System.nanoTime(); long b1 = mx.getThreadAllocatedBytes(tid);
      for (int i = 0; i < n; i++) sink += s.getEstimate(items[i]);
      long t2 = System.nanoTime(); long b2 = mx.getThreadAllocatedBytes(tid);
      if (round >= 3) System.out.printf("round %d: update %.1f ns/op, %.1f B/op | estimate %.1f ns/op, %.1f B/op%n", round,
        (t1-t0)/(double)n, (b1-b0)/(double)n, (t2-t1)/(double)n, (b2-b1)/(double)n);
    }
    System.out.println("sink " + sink);
  }
}
