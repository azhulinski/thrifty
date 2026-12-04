package resalemarket.common.events

import io.circe.{Codec, Json}

import java.time.Instant
import java.util.UUID

/** Wire format of every Kafka event; `eventId` is the consumers' idempotency key. */
final case class EventEnvelope(
    eventId: UUID,
    eventType: String,
    schemaVersion: Int,
    aggregateId: UUID,
    occurredAt: Instant,
    correlationId: String,
    payload: Json
) derives Codec.AsObject
