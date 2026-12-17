# Skyline

**Idempotency replay.** After stopping producer and consumer (queue drained), I reopened message id 1 (New York) by clearing its consumed timestamp, then ran the consumer in single-batch mode. It reported 1 received message, 0 inserted, 1 duplicate, 0 invalid, in 6 ms. Observations stayed at 536 while the consumed count rose to 537 and duplicates skipped rose to 1. This is the redelivery path after a crash between commit and ack.
