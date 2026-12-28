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

package org.apache.tez.runtime.library.sort;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hadoop.io.serializer.Serializer;
import org.apache.tez.common.counters.TezCounter;
import org.junit.Test;

import org.apache.celeborn.client.CelebornTezWriter;
import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.tez.plugin.util.CelebornTezUtils;

public class CelebornSortBasedPusherSuiteJ {

  @Test
  public void testRawOverflowingAssignmentThrowsNegativeArraySize() {
    assertRawSizeThrowsNegativeArraySize((int) (2048L << 20));
    assertRawSizeThrowsNegativeArraySize((int) (4055L << 20));
  }

  @Test
  public void testPositiveCappedBufferSizeAllocates() {
    int capped = CelebornTezUtils.capSortBufferBytes(4055L << 20);

    CelebornSortBasedPusher<Object, Object> pusher = newPusher(capped, (int) (capped * 0.8));

    assertTrue(capped > 0);
    pusher.close();
  }

  private static void assertRawSizeThrowsNegativeArraySize(int rawSize) {
    assertTrue(rawSize < 0);
    try {
      newPusher(rawSize, rawSize);
      fail("Expected NegativeArraySizeException for raw size " + rawSize);
    } catch (NegativeArraySizeException expected) {
    }
  }

  @SuppressWarnings("unchecked")
  private static CelebornSortBasedPusher<Object, Object> newPusher(
      int maxIOBufferSize, int spillIOBufferSize) {
    Serializer<Object> keySerializer = mock(Serializer.class);
    Serializer<Object> valSerializer = mock(Serializer.class);
    TezCounter bytesCounter = mock(TezCounter.class);
    TezCounter recordsCounter = mock(TezCounter.class);
    CelebornTezWriter writer = mock(CelebornTezWriter.class);
    when(writer.getNumPartitions()).thenReturn(1);
    return new CelebornSortBasedPusher<>(
        keySerializer,
        valSerializer,
        maxIOBufferSize,
        spillIOBufferSize,
        null,
        bytesCounter,
        recordsCounter,
        writer,
        new CelebornConf(),
        false);
  }
}
