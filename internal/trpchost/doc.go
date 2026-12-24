// Package trpchost owns tRPC lifecycle, loopback status endpoints and supervision.
// Business scheduling and provider behavior remain in package monitor.
// Status and admin listeners stay on loopback. MONITOR_STATUS_TOKEN optionally
// protects /status and /metrics with constant-time bearer comparison.
package trpchost
