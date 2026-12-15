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

package io.cdap.plugin.kafka.alertpublisher;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.Assert;
import org.junit.Test;

import java.util.Properties;

/**
 * Unit tests for {@link KafkaAlertPublisher} producer properties.
 */
public class KafkaAlertPublisherTest {

  @Test
  public void testDefaultsAcksToOne() {
    KafkaAlertPublisher publisher = new KafkaAlertPublisher(
      new KafkaAlertPublisher.Config("localhost:9092", "alerts", null));
    Properties props = publisher.buildProducerProperties("alerts-stage");
    ProducerConfig producerConfig = new ProducerConfig(props);
    Assert.assertEquals("1", producerConfig.getString(ProducerConfig.ACKS_CONFIG));
    Assert.assertFalse(producerConfig.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
  }

  @Test
  public void testExplicitUserAcksIsRespected() {
    KafkaAlertPublisher publisher = new KafkaAlertPublisher(
      new KafkaAlertPublisher.Config("localhost:9092", "alerts", "acks:all"));
    Properties props = publisher.buildProducerProperties("alerts-stage");
    ProducerConfig producerConfig = new ProducerConfig(props);
    // Kafka normalizes acks="all" to "-1" in ProducerConfig.
    Assert.assertEquals("-1", producerConfig.getString(ProducerConfig.ACKS_CONFIG));
  }

  @Test
  public void testEnablingIdempotenceUsesKafkaDefaultAcksAll() {
    KafkaAlertPublisher publisher = new KafkaAlertPublisher(
      new KafkaAlertPublisher.Config("localhost:9092", "alerts", "enable.idempotence:true"));
    Properties props = publisher.buildProducerProperties("alerts-stage");
    ProducerConfig producerConfig = new ProducerConfig(props);
    // Kafka normalizes acks="all" to "-1" in ProducerConfig.
    Assert.assertEquals("-1", producerConfig.getString(ProducerConfig.ACKS_CONFIG));
    Assert.assertTrue(producerConfig.getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
  }
}
