// Package outbox provides the transactional outbox: Write records an event
// in the caller's transaction, the Relay publishes unpublished events to
// NATS JetStream, and Apply lets a consumer apply each event once using
// consumer_dedup in its own transaction. Delivery is at-least-once; dedup
// makes the effects exactly-once.
package outbox
