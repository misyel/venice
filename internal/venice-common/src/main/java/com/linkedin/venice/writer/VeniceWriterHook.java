package com.linkedin.venice.writer;

/**
 * Callback hook invoked by {@link VeniceWriter} after size validation and before producing a record
 * to the pub-sub system. Not invoked for records rejected by size checks (RecordTooLargeException).
 * Set via {@link VeniceWriterOptions.Builder#setWriterHook(VeniceWriterHook)} at construction time.
 * Push tasks may also consult {@link #shouldApplyIncrementalPushThrottling()} before acquiring
 * their static record-rate permit, independently of record size validation.
 *
 * Threading: Called on the caller's thread (the thread invoking {@link VeniceWriter#put},
 * {@link VeniceWriter#delete}, or {@link VeniceWriter#update}) without holding partition locks.
 * Implementations must be thread-safe (multiple threads may call concurrently).
 *
 * Exception handling: Exceptions thrown from {@link #onBeforeProduce} will propagate up and
 * fail the write. Implementations should handle their own errors if they do not want to break
 * the write path.
 *
 * Chunking: For large records that get chunked, the hook fires once with the original
 * pre-chunking sizes, not per-chunk.
 */
public interface VeniceWriterHook {
  enum OperationType {
    PUT, DELETE, UPDATE
  }

  /**
   * Whether a push task should apply its configured static incremental-push record-rate limiter.
   * Evaluated before each eligible record's static permit is acquired. Returning {@code false}
   * skips only that permit; it does not disable {@link #onBeforeProduce} or discard limiter state.
   * The default preserves static throttling. Ordinary runtime failures retain static throttling;
   * interruption-related failures propagate to the caller.
   *
   * @return {@code true} to retain static throttling, or {@code false} when the hook supplies backpressure
   */
  default boolean shouldApplyIncrementalPushThrottling() {
    return true;
  }

  /**
   * Called with serialized byte sizes before producing to the pub-sub system.
   * May block to apply backpressure (e.g., quota throttling).
   *
   * @param operationType the type of write operation (PUT, DELETE, or UPDATE)
   * @param keySizeBytes serialized key size in bytes
   * @param valueSizeBytes serialized value/update-payload size in bytes (0 for deletes)
   */
  void onBeforeProduce(OperationType operationType, int keySizeBytes, int valueSizeBytes);
}
