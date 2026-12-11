/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.kafka.sink;

import org.apache.hadoop.conf.Configuration;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.Assert;
import org.junit.Test;

import java.util.Properties;

/**
 * Unit tests for {@link KafkaOutputFormat} producer properties.
 */
public class KafkaOutputFormatTest {

  private Configuration baseConfig(boolean async) {
    Configuration conf = new Configuration(false);
    conf.set(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    conf.set(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getCanonicalName());
    conf.set(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getCanonicalName());
    conf.set("compression.type", "none");
    conf.set("async", String.valueOf(async));
    conf.set("additional." + ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
    return conf;
  }

  @Test
  public void testSyncDefaultsAcksToOne() {
    Properties props = KafkaOutputFormat.buildProducerProperties(baseConfig(false));
    ProducerConfig producerConfig = new ProducerConfig(props);
    Assert.assertEquals("1", producerConfig.getString(ProducerConfig.ACKS_CONFIG));
    Assert.assertFalse(producerConfig.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
  }

  @Test
  public void testAsyncDefaultsAcksToOne() {
    Properties props = KafkaOutputFormat.buildProducerProperties(baseConfig(true));
    ProducerConfig producerConfig = new ProducerConfig(props);
    Assert.assertEquals("1", producerConfig.getString(ProducerConfig.ACKS_CONFIG));
    Assert.assertFalse(producerConfig.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
  }

  @Test
  public void testExplicitUserAcksIsRespected() {
    Configuration conf = baseConfig(false);
    conf.set("additional." + ProducerConfig.ACKS_CONFIG, "all");
    Properties props = KafkaOutputFormat.buildProducerProperties(conf);
    ProducerConfig producerConfig = new ProducerConfig(props);
    // Kafka normalizes acks="all" to "-1" in ProducerConfig.
    Assert.assertEquals("-1", producerConfig.getString(ProducerConfig.ACKS_CONFIG));
  }

  @Test
  public void testEnablingIdempotenceUsesKafkaDefaultAcksAll() {
    Configuration conf = baseConfig(false);
    conf.set("additional." + ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    Properties props = KafkaOutputFormat.buildProducerProperties(conf);
    ProducerConfig producerConfig = new ProducerConfig(props);
    // Kafka normalizes acks="all" to "-1" in ProducerConfig.
    Assert.assertEquals("-1", producerConfig.getString(ProducerConfig.ACKS_CONFIG));
    Assert.assertTrue(producerConfig.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
  }

  @Test
  public void testAsyncEnablingIdempotenceUsesKafkaDefaultAcksAll() {
    Configuration conf = baseConfig(true);
    conf.set("additional." + ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    Properties props = KafkaOutputFormat.buildProducerProperties(conf);
    ProducerConfig producerConfig = new ProducerConfig(props);
    // Kafka normalizes acks="all" to "-1" in ProducerConfig.
    Assert.assertEquals("-1", producerConfig.getString(ProducerConfig.ACKS_CONFIG));
    Assert.assertTrue(producerConfig.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
  }

  @Test
  public void testMissingIdempotenceLeavesAcksUnset() {
    Configuration conf = baseConfig(false);
    conf.unset("additional." + ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG);
    Properties props = KafkaOutputFormat.buildProducerProperties(conf);
    Assert.assertNull(props.getProperty(ProducerConfig.ACKS_CONFIG));
  }
}
