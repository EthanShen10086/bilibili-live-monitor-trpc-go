// Package monitor coordinates scheduled observations and durable notifications.
// Provider, storage, queue, clock, telemetry and optional transcript ports are
// injected into the worker; framework lifecycle and status HTTP handlers belong
// to package trpchost. Transcript RPCs never participate in notification delivery.
package monitor
