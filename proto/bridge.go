package proto

import "encoding/json"

// FrameKind identifies the message type multiplexed across the wmsg-bridge stdio pipe.
type FrameKind string

const (
	FrameRequest  FrameKind = "req"
	FrameResponse FrameKind = "res"
	FrameEvent    FrameKind = "event"
	FrameClose    FrameKind = "close"
)

// Frame is a single newline-delimited JSON packet exchanged between host BridgeManager
// and the in-container wmsg-bridge process.
type Frame struct {
	ID      uint64            `json:"id"`
	Kind    FrameKind         `json:"kind"`
	Method  string            `json:"method,omitempty"`
	Path    string            `json:"path,omitempty"`
	Status  int               `json:"status,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
	Error   string            `json:"error,omitempty"`
}
