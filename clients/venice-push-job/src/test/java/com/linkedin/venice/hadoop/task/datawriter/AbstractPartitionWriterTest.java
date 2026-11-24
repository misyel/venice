package com.linkedin.venice.hadoop.task.datawriter;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.expectThrows;

import com.linkedin.venice.exceptions.VeniceException;
import com.linkedin.venice.hadoop.engine.EngineTaskConfigProvider;
import com.linkedin.venice.pubsub.api.PubSubProduceResult;
import com.linkedin.venice.pubsub.api.PubSubProducerAdapter;
import com.linkedin.venice.pubsub.api.PubSubProducerCallback;
import com.linkedin.venice.throttle.TokenBucket;
import com.linkedin.venice.utils.VeniceProperties;
import com.linkedin.venice.vpj.VenicePushJobConstants;
import com.linkedin.venice.writer.AbstractVeniceWriter;
import com.linkedin.venice.writer.VeniceWriter;
import com.linkedin.venice.writer.VeniceWriterFactory;
import com.linkedin.venice.writer.VeniceWriterHook;
import com.linkedin.venice.writer.VeniceWriterOptions;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Iterator;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class AbstractPartitionWriterTest {
  private static final byte[] DUMMY_DATA = new byte[] { 0, 1, 2 };
  private static final byte[] EMPTY_BYTES = new byte[0];

  @Test(expectedExceptions = VeniceException.class, expectedExceptionsMessageRegExp = "Found replication metadata without a valid schema id")
  public void testInvalidRmdSchemaWithValidRmdPayload() {
    AbstractPartitionWriter.VeniceWriterMessage message = new AbstractPartitionWriter.VeniceWriterMessage(
        DUMMY_DATA,
        DUMMY_DATA,
        1,
        -1,
        ByteBuffer.wrap(DUMMY_DATA),
        mock(PubSubProducerCallback.class),
        false,
        1);
    message.getConsumer().accept(mock(VeniceWriter.class));
  }

  @Test(expectedExceptions = VeniceException.class, expectedExceptionsMessageRegExp = "Found empty replication metadata")
  public void testInvalidRmdSchemaWithInvalidRmdPayload() {
    AbstractPartitionWriter.VeniceWriterMessage message = new AbstractPartitionWriter.VeniceWriterMessage(
        DUMMY_DATA,
        DUMMY_DATA,
        1,
        -1,
        ByteBuffer.wrap(EMPTY_BYTES),
        mock(PubSubProducerCallback.class),
        false,
        1);
    message.getConsumer().accept(mock(VeniceWriter.class));
  }

  @Test
  public void testExtractNormalRecord() throws Exception {
    // Normal record with non-empty value and RMD, default schema IDs → uses global fallback
    TestablePartitionWriter writer = createConfiguredWriter(10, 5);

    byte[] keyBytes = "test-key".getBytes();
    byte[] valueBytes = "test-value".getBytes();
    byte[] rmdBytes = "test-rmd".getBytes();

    AbstractPartitionWriter.VeniceRecordWithMetadata record =
        new AbstractPartitionWriter.VeniceRecordWithMetadata(valueBytes, rmdBytes);
    Iterator<AbstractPartitionWriter.VeniceRecordWithMetadata> values = Collections.singletonList(record).iterator();

    AbstractPartitionWriter.VeniceWriterMessage message =
        writer.testExtract(keyBytes, values, mock(DataWriterTaskTracker.class));

    assertNotNull(message);
    assertEquals(message.getKeyBytes(), keyBytes);
    assertEquals(message.getValueBytes(), valueBytes);
    assertEquals(message.getValueSchemaId(), 10);
    assertEquals(message.getRmdVersionId(), 5);
  }

  @Test
  public void testExtractPerRecordSchemaIds() throws Exception {
    TestablePartitionWriter writer = createConfiguredWriter(10, 5);

    byte[] keyBytes = "test-key".getBytes();
    byte[] valueBytes = "test-value".getBytes();
    byte[] rmdBytes = "test-rmd".getBytes();

    AbstractPartitionWriter.VeniceRecordWithMetadata record =
        new AbstractPartitionWriter.VeniceRecordWithMetadata(valueBytes, rmdBytes, 42, 7);
    Iterator<AbstractPartitionWriter.VeniceRecordWithMetadata> values = Collections.singletonList(record).iterator();

    AbstractPartitionWriter.VeniceWriterMessage message =
        writer.testExtract(keyBytes, values, mock(DataWriterTaskTracker.class));

    assertNotNull(message);
    assertEquals(message.getValueSchemaId(), 42);
    assertEquals(message.getRmdVersionId(), 7);
  }

  @Test
  public void testExtractNullValueNullRmdDropped() throws Exception {
    TestablePartitionWriter writer = createConfiguredWriter(10, 5);

    byte[] keyBytes = "test-key".getBytes();

    AbstractPartitionWriter.VeniceRecordWithMetadata record =
        new AbstractPartitionWriter.VeniceRecordWithMetadata(null, null);
    Iterator<AbstractPartitionWriter.VeniceRecordWithMetadata> values = Collections.singletonList(record).iterator();

    AbstractPartitionWriter.VeniceWriterMessage message =
        writer.testExtract(keyBytes, values, mock(DataWriterTaskTracker.class));

    assertNull(message);
  }

  @Test
  public void testExtractEmptyRmdTreatedAsNull() throws Exception {
    // Empty RMD → treated as null. Non-null value → record is kept.
    TestablePartitionWriter writer = createConfiguredWriter(10, 5);

    byte[] keyBytes = "test-key".getBytes();
    byte[] valueBytes = "test-value".getBytes();
    byte[] emptyRmd = new byte[0];

    AbstractPartitionWriter.VeniceRecordWithMetadata record =
        new AbstractPartitionWriter.VeniceRecordWithMetadata(valueBytes, emptyRmd);
    Iterator<AbstractPartitionWriter.VeniceRecordWithMetadata> values = Collections.singletonList(record).iterator();

    AbstractPartitionWriter.VeniceWriterMessage message =
        writer.testExtract(keyBytes, values, mock(DataWriterTaskTracker.class));

    assertNotNull(message);
    assertEquals(message.getValueBytes(), valueBytes);
    assertEquals(message.getValueSchemaId(), 10);
    assertEquals(message.getRmdVersionId(), 5);
  }

  @Test
  public void testExtractNullValueWithRmdKept() throws Exception {
    // Null value but non-null RMD → record is kept (DELETE with RMD)
    TestablePartitionWriter writer = createConfiguredWriter(10, 5);

    byte[] keyBytes = "test-key".getBytes();
    byte[] rmdBytes = "test-rmd".getBytes();

    AbstractPartitionWriter.VeniceRecordWithMetadata record =
        new AbstractPartitionWriter.VeniceRecordWithMetadata(null, rmdBytes, 42, 7);
    Iterator<AbstractPartitionWriter.VeniceRecordWithMetadata> values = Collections.singletonList(record).iterator();

    AbstractPartitionWriter.VeniceWriterMessage message =
        writer.testExtract(keyBytes, values, mock(DataWriterTaskTracker.class));

    assertNotNull(message);
    assertNull(message.getValueBytes()); // Delete
    assertEquals(message.getValueSchemaId(), 42);
    assertEquals(message.getRmdVersionId(), 7);
  }

  @Test
  public void testExtractWithPerRecordSchemaIdNegativeUsesGlobalFallback() throws Exception {
    TestablePartitionWriter writer = createConfiguredWriter(1, 5);

    byte[] keyBytes = "test-key".getBytes();
    byte[] valueBytes = "test-value".getBytes();

    AbstractPartitionWriter.VeniceRecordWithMetadata record =
        new AbstractPartitionWriter.VeniceRecordWithMetadata(valueBytes, null, -1, -1);
    Iterator<AbstractPartitionWriter.VeniceRecordWithMetadata> values = Collections.singletonList(record).iterator();

    AbstractPartitionWriter.VeniceWriterMessage message =
        writer.testExtract(keyBytes, values, mock(DataWriterTaskTracker.class));

    assertNotNull(message);
    assertEquals(message.getValueBytes(), valueBytes);
    assertEquals(message.getValueSchemaId(), 1); // Global fallback
    assertEquals(message.getRmdVersionId(), 5); // Global fallback
  }

  /**
   * Minimal concrete subclass of AbstractPartitionWriter for testing extract().
   */
  private static class TestablePartitionWriter extends AbstractPartitionWriter {
    @Override
    protected void configureTask(VeniceProperties props) {
      // No-op for testing
    }

    AbstractPartitionWriter.VeniceWriterMessage testExtract(
        byte[] keyBytes,
        Iterator<AbstractPartitionWriter.VeniceRecordWithMetadata> values,
        DataWriterTaskTracker tracker) {
      return extract(keyBytes, values, tracker);
    }
  }

  @Test
  public void testCloseEndsSegmentsWhenTaskSucceeded() throws Exception {
    TestablePartitionWriter writer = createConfiguredWriter(1, -1);
    AbstractVeniceWriter<byte[], byte[], byte[]> veniceWriter = mock(AbstractVeniceWriter.class);
    writer.setVeniceWriter(veniceWriter);

    writer.close();

    verify(veniceWriter).close(true);
  }

  @Test
  public void testCloseDoesNotEndSegmentsWhenTaskFailed() throws Exception {
    TestablePartitionWriter writer = createConfiguredWriter(1, -1);
    AbstractVeniceWriter<byte[], byte[], byte[]> veniceWriter = mock(AbstractVeniceWriter.class);
    writer.setVeniceWriter(veniceWriter);

    writer.markTaskFailed();
    writer.close();

    verify(veniceWriter).close(false);
  }

  @DataProvider
  public Object[][] staticThrottlingHooks() {
    return new Object[][] { { null }, { DefaultThrottlingHook.class } };
  }

  @Test(dataProvider = "staticThrottlingHooks")
  public void testStaticThrottlingPreservedByDefault(Class<? extends VeniceWriterHook> hookClass) throws Exception {
    try (ConfiguredPartitionWriter writer = new ConfiguredPartitionWriter(hookClass, true)) {
      TokenBucket limiter = (TokenBucket) writer.getRecordsThrottler();
      long initialTokens = limiter.getStaleTokenCount();

      writer.invokeThrottleForTesting(mock(DataWriterTaskTracker.class));

      assertEquals(limiter.getStaleTokenCount(), initialTokens - 1);
    }
  }

  @Test(timeOut = 10000)
  public void testStaticThrottlingTransitionsPreserveProductionHook() throws Exception {
    try (ConfiguredPartitionWriter writer = new ConfiguredPartitionWriter(ControlledThrottlingHook.class, true)) {
      ControlledThrottlingHook hook = (ControlledThrottlingHook) writer.hook;
      when(hook.decision.shouldApplyIncrementalPushThrottling()).thenReturn(true, false, true);
      TokenBucket limiter = (TokenBucket) writer.getRecordsThrottler();
      long initialTokens = limiter.getStaleTokenCount();
      DataWriterTaskTracker tracker = mock(DataWriterTaskTracker.class);
      int[] expectedPermits = { 1, 1, 2 };
      for (int i = 0; i < expectedPermits.length; i++) {
        writer.processValuesForKey(
            DUMMY_DATA,
            Collections.singletonList(new AbstractPartitionWriter.VeniceRecordWithMetadata(DUMMY_DATA, null))
                .iterator(),
            tracker);
        assertEquals(limiter.getStaleTokenCount(), initialTokens - expectedPermits[i]);
        verify(hook.production, times(i + 1))
            .onBeforeProduce(VeniceWriterHook.OperationType.PUT, DUMMY_DATA.length, DUMMY_DATA.length);
        assertSame(writer.getRecordsThrottler(), limiter);
      }
      verify(hook.decision, times(3)).shouldApplyIncrementalPushThrottling();
      verify(tracker, times(3)).trackRecordSentToPubSub();
    }
  }

  @Test
  public void testHookDecisionFailureRetainsStaticThrottling() throws Exception {
    try (ConfiguredPartitionWriter writer = new ConfiguredPartitionWriter(ControlledThrottlingHook.class, true)) {
      ControlledThrottlingHook hook = (ControlledThrottlingHook) writer.hook;
      when(hook.decision.shouldApplyIncrementalPushThrottling())
          .thenThrow(new IllegalStateException("Decision unavailable"));
      TokenBucket limiter = (TokenBucket) writer.getRecordsThrottler();
      long initialTokens = limiter.getStaleTokenCount();

      writer.invokeThrottleForTesting(mock(DataWriterTaskTracker.class));

      assertEquals(limiter.getStaleTokenCount(), initialTokens - 1);
    }
  }

  @Test
  public void testInterruptedHookDecisionPropagates() throws Exception {
    try (ConfiguredPartitionWriter writer = new ConfiguredPartitionWriter(ControlledThrottlingHook.class, true)) {
      ControlledThrottlingHook hook = (ControlledThrottlingHook) writer.hook;
      RuntimeException failure = new VeniceException("Decision interrupted", new InterruptedException());
      when(hook.decision.shouldApplyIncrementalPushThrottling()).thenThrow(failure);
      TokenBucket limiter = (TokenBucket) writer.getRecordsThrottler();
      long initialTokens = limiter.getStaleTokenCount();

      assertSame(
          expectThrows(VeniceException.class, () -> writer.invokeThrottleForTesting(mock(DataWriterTaskTracker.class))),
          failure);
      assertEquals(limiter.getStaleTokenCount(), initialTokens);
    }
  }

  @Test
  public void testHookDecisionNotConsultedWithoutStaticLimiter() throws Exception {
    try (ConfiguredPartitionWriter writer = new ConfiguredPartitionWriter(ControlledThrottlingHook.class, false)) {
      ControlledThrottlingHook hook = (ControlledThrottlingHook) writer.hook;

      writer.invokeThrottleForTesting(mock(DataWriterTaskTracker.class));

      assertNull(writer.getRecordsThrottler());
      verify(hook.decision, never()).shouldApplyIncrementalPushThrottling();
    }
  }

  private static class ConfiguredPartitionWriter extends AbstractPartitionWriter {
    private VeniceWriterHook hook;

    ConfiguredPartitionWriter(Class<? extends VeniceWriterHook> hookClass, boolean enableLimiter) {
      Properties properties = new Properties();
      properties.setProperty(VenicePushJobConstants.TOPIC_PROP, "testStore_rt");
      properties.setProperty(VenicePushJobConstants.PARTITION_COUNT, "1");
      properties.setProperty(VenicePushJobConstants.VALUE_SCHEMA_ID_PROP, "1");
      properties.setProperty(VenicePushJobConstants.INCREMENTAL_PUSH, "true");
      properties.setProperty(
          VenicePushJobConstants.INCREMENTAL_PUSH_WRITE_QUOTA_RECORDS_PER_SECOND_PER_PARTITION,
          enableLimiter ? "10" : "0");
      properties
          .setProperty(VenicePushJobConstants.INCREMENTAL_PUSH_RATE_LIMITER_TYPE, "TOKEN_BUCKET_INCREMENTAL_REFILL");
      if (hookClass != null) {
        properties.setProperty(VenicePushJobConstants.PUSH_JOB_WRITER_HOOK_CLASS, hookClass.getName());
      }
      EngineTaskConfigProvider provider = mock(EngineTaskConfigProvider.class);
      when(provider.getJobProps()).thenReturn(properties);
      configure(provider);
      PubSubProducerAdapter producer = mock(PubSubProducerAdapter.class);
      PubSubProduceResult result = mock(PubSubProduceResult.class);
      when(producer.sendMessage(any(), any(), any(), any(), any(), any())).thenAnswer(invocation -> {
        PubSubProducerCallback callback = invocation.getArgument(5);
        if (callback != null) {
          callback.onCompletion(result, null);
        }
        return CompletableFuture.completedFuture(result);
      });
      VeniceWriterFactory factory = mock(VeniceWriterFactory.class);
      when(factory.createVeniceWriter(any())).thenAnswer(invocation -> {
        VeniceWriterOptions options = invocation.getArgument(0);
        hook = options.getWriterHook();
        return new VeniceWriter<>(options, VeniceProperties.empty(), producer);
      });
      setVeniceWriterFactory(factory);
      setVeniceWriter(createBasicVeniceWriter());
    }
  }

  public static class DefaultThrottlingHook implements VeniceWriterHook {
    final VeniceWriterHook production = mock(VeniceWriterHook.class);

    public DefaultThrottlingHook(String storeName, VeniceProperties properties) {
    }

    @Override
    public void onBeforeProduce(OperationType operationType, int keySizeBytes, int valueSizeBytes) {
      production.onBeforeProduce(operationType, keySizeBytes, valueSizeBytes);
    }
  }

  public static class ControlledThrottlingHook extends DefaultThrottlingHook {
    final VeniceWriterHook decision = mock(VeniceWriterHook.class);

    public ControlledThrottlingHook(String storeName, VeniceProperties properties) {
      super(storeName, properties);
    }

    @Override
    public boolean shouldApplyIncrementalPushThrottling() {
      return decision.shouldApplyIncrementalPushThrottling();
    }
  }

  private TestablePartitionWriter createConfiguredWriter(int globalValueSchemaId, int globalRmdSchemaId)
      throws Exception {
    TestablePartitionWriter writer = new TestablePartitionWriter();

    Properties props = new Properties();
    AbstractPartitionWriter.DuplicateKeyPrinter printer =
        new AbstractPartitionWriter.DuplicateKeyPrinter(new VeniceProperties(props));

    setField(writer, "duplicateKeyPrinter", printer);
    setField(writer, "valueSchemaId", globalValueSchemaId);
    setField(writer, "rmdSchemaId", globalRmdSchemaId);
    setField(writer, "callback", mock(PubSubProducerCallback.class));

    return writer;
  }

  private static void setField(Object target, String fieldName, Object value) throws Exception {
    Field field = AbstractPartitionWriter.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(target, value);
  }
}
