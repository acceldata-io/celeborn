/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.tez.plugin.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import org.junit.Test;

import org.apache.celeborn.common.exception.CelebornRuntimeException;

public class CelebornTezUtilsSuiteJ {

  @Test
  public void testCapSortBufferBytesBoundariesAndOverflow() {
    long max = CelebornTezUtils.MAX_SORT_BUFFER_BYTES;

    assertEquals(1, CelebornTezUtils.capSortBufferBytes(1L));
    assertEquals(1024L << 20, CelebornTezUtils.capSortBufferBytes(1024L << 20));
    assertEquals(max, CelebornTezUtils.capSortBufferBytes(max));

    long[] oversized = {
      max + 1,
      2048L << 20,
      3000L << 20,
      4055L << 20,
      4095L << 20,
      4096L << 20,
      4097L << 20,
      5000L << 20,
      6144L << 20,
      (long) Integer.MAX_VALUE + 1
    };

    for (long size : oversized) {
      assertEquals(max, CelebornTezUtils.capSortBufferBytes(size));
    }
  }

  @Test
  public void testRawCastOverflowsForOversizedAssignments() {
    assertEquals(Integer.MIN_VALUE, (int) (2048L << 20));
    assertEquals(-42991616, (int) (4055L << 20));
    assertEquals(0, (int) (4096L << 20));
    assertEquals(1 << 20, (int) (4097L << 20));
  }

  @Test
  public void testCapSortBufferBytesRejectsNonPositiveSize() {
    assertRejectsNonPositive(0L);
    assertRejectsNonPositive(-1L);
  }

  private static void assertRejectsNonPositive(long requestedBytes) {
    try {
      CelebornTezUtils.capSortBufferBytes(requestedBytes);
      fail("Expected CelebornRuntimeException for a non-positive sort buffer");
    } catch (CelebornRuntimeException e) {
      assertTrue(e.getMessage().contains("must be positive"));
    }
  }
}
