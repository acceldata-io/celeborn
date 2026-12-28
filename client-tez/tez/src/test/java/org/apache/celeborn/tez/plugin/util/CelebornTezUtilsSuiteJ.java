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
  public void testCapSortBufferBytesKeepsSafeSizes() {
    assertEquals(1024 << 20, CelebornTezUtils.capSortBufferBytes(1024L << 20));
    assertEquals(
        CelebornTezUtils.MAX_SORT_BUFFER_BYTES,
        CelebornTezUtils.capSortBufferBytes(CelebornTezUtils.MAX_SORT_BUFFER_BYTES));
  }

  @Test
  public void testCapSortBufferBytesCapsOverflowingAssignment() {
    long assignedBytes = 4055L << 20;
    assertEquals(-42991616, (int) assignedBytes);
    int capped = CelebornTezUtils.capSortBufferBytes(assignedBytes);
    assertEquals(CelebornTezUtils.MAX_SORT_BUFFER_BYTES, capped);
    assertTrue(capped > 0);
  }

  @Test
  public void testCapSortBufferBytesRejectsNonPositiveSize() {
    try {
      CelebornTezUtils.capSortBufferBytes(0);
      fail("Expected CelebornRuntimeException for a non-positive sort buffer");
    } catch (CelebornRuntimeException e) {
      assertTrue(e.getMessage().contains("must be positive"));
    }
  }
}
