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

package org.apache.tez.runtime.library.common.writers;

import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.tez.common.counters.TezCounter;
import org.apache.tez.common.counters.TezCounters;
import org.apache.tez.runtime.api.OutputContext;
import org.apache.tez.runtime.library.api.TezRuntimeConfiguration;
import org.junit.Test;

import org.apache.celeborn.client.CelebornTezWriter;
import org.apache.celeborn.common.CelebornConf;

public class CelebornUnorderedPartitionedKVWriterSuiteJ {

  @Test
  public void testWriterCapsOverflowingAssignedMemory() throws Exception {
    long assignedBytes = 4055L << 20;

    CelebornUnorderedPartitionedKVWriter writer = newWriter(assignedBytes);

    assertTrue(writer.getNumRecordsPerPartition().length == 1);
    writer.close();
  }

  private static CelebornUnorderedPartitionedKVWriter newWriter(long availableMemoryBytes) {
    OutputContext outputContext = mock(OutputContext.class);
    TezCounters counters = mock(TezCounters.class);
    TezCounter counter = mock(TezCounter.class);
    when(outputContext.getCounters()).thenReturn(counters);
    when(counters.findCounter(any())).thenReturn(counter);

    Configuration conf = new Configuration(false);
    conf.set(TezRuntimeConfiguration.TEZ_RUNTIME_KEY_CLASS, Text.class.getName());
    conf.set(TezRuntimeConfiguration.TEZ_RUNTIME_VALUE_CLASS, Text.class.getName());
    conf.set(
        TezRuntimeConfiguration.TEZ_RUNTIME_PARTITIONER_CLASS,
        "org.apache.tez.runtime.library.partitioner.HashPartitioner");

    CelebornTezWriter celebornTezWriter = mock(CelebornTezWriter.class);
    when(celebornTezWriter.getNumPartitions()).thenReturn(1);

    return new CelebornUnorderedPartitionedKVWriter(
        outputContext, conf, 1, availableMemoryBytes, celebornTezWriter, new CelebornConf());
  }
}
