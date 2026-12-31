package chat

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"ai-agent-world/core"
	"ai-agent-world/proto"
)

// SendFrameFunc writes a protocol frame back over the wmsg-bridge pipe.
type SendFrameFunc func(proto.Frame) error

// HandleBridgeRequest dispatches an HTTP-like request frame originating from inside
// an agent's container via wmsg-bridge. Sender identity is ALWAYS taken from agentID
// (pinned to the bridge pipe), never from request headers or payload.
func (s *Service) HandleBridgeRequest(ctx context.Context, agentID core.AgentID, req proto.Frame, send SendFrameFunc) {
	u, err := url.Parse(req.Path)
	if err != nil {
		writeBridgeErr(send, req.ID, http.StatusBadRequest, "invalid path")
		return
	}
	path := strings.TrimRight(u.Path, "/")
	if path == "" {
		path = "/"
	}
	method := strings.ToUpper(req.Method)

	switch {
	case method == http.MethodPost && path == "/v1/messages":
		s.handleBridgeSend(agentID, req, send)
	case method == http.MethodGet && path == "/v1/messages":
		s.handleBridgeRead(agentID, req.ID, u.Query(), send)
	case method == http.MethodGet && path == "/v1/stream":
		s.handleBridgeStream(ctx, agentID, req.ID, u.Query(), send)
	case method == http.MethodGet && path == "/v1/channels":
		writeBridgeJSON(send, req.ID, http.StatusOK, map[string]any{"channels": s.ListChannels()})
	case method == http.MethodPost && path == "/v1/channels":
		s.handleBridgeCreateChannel(agentID, req, send)
	case method == http.MethodPost && strings.HasPrefix(path, "/v1/channels/") && strings.HasSuffix(path, "/join"):
		name := strings.TrimSuffix(strings.TrimPrefix(path, "/v1/channels/"), "/join")
		ch, err := s.JoinChannel(agentID, name)
		if err != nil {
			writeBridgeErr(send, req.ID, http.StatusBadRequest, err.Error())
			return
		}
		writeBridgeJSON(send, req.ID, http.StatusOK, ch)
	case method == http.MethodPost && strings.HasPrefix(path, "/v1/channels/") && strings.HasSuffix(path, "/leave"):
		name := strings.TrimSuffix(strings.TrimPrefix(path, "/v1/channels/"), "/leave")
		if err := s.LeaveChannel(agentID, name); err != nil {
			writeBridgeErr(send, req.ID, http.StatusBadRequest, err.Error())
			return
		}
		writeBridgeJSON(send, req.ID, http.StatusOK, map[string]any{"ok": true})
	case method == http.MethodGet && path == "/v1/who":
		writeBridgeJSON(send, req.ID, http.StatusOK, map[string]any{"agents": s.ListAgents()})
	default:
		writeBridgeErr(send, req.ID, http.StatusNotFound, "unknown endpoint")
	}
}

func (s *Service) handleBridgeSend(agentID core.AgentID, req proto.Frame, send SendFrameFunc) {
	var body struct {
		To   string `json:"to"`
		Body string `json:"body"`
	}
	if err := json.Unmarshal(req.Body, &body); err != nil {
		writeBridgeErr(send, req.ID, http.StatusBadRequest, "invalid JSON body")
		return
	}
	msg, err := s.Send(agentID, body.To, body.Body, core.SourceContainer)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "rate limit") {
			status = http.StatusTooManyRequests
		}
		writeBridgeErr(send, req.ID, status, err.Error())
		return
	}
	writeBridgeJSON(send, req.ID, http.StatusCreated, msg)
}

func (s *Service) handleBridgeRead(agentID core.AgentID, reqID uint64, q url.Values, send SendFrameFunc) {
	target := q.Get("target")
	sinceID, _ := strconv.ParseInt(q.Get("since"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	msgs := s.Read(agentID, target, sinceID, limit)
	writeBridgeJSON(send, reqID, http.StatusOK, map[string]any{"messages": msgs})
}

func (s *Service) handleBridgeCreateChannel(agentID core.AgentID, req proto.Frame, send SendFrameFunc) {
	var body struct {
		Name  string `json:"name"`
		Topic string `json:"topic"`
	}
	if err := json.Unmarshal(req.Body, &body); err != nil {
		writeBridgeErr(send, req.ID, http.StatusBadRequest, "invalid JSON body")
		return
	}
	ch, err := s.CreateChannel(agentID, body.Name, body.Topic)
	if err != nil {
		writeBridgeErr(send, req.ID, http.StatusBadRequest, err.Error())
		return
	}
	writeBridgeJSON(send, req.ID, http.StatusCreated, ch)
}

func (s *Service) handleBridgeStream(ctx context.Context, agentID core.AgentID, reqID uint64, q url.Values, send SendFrameFunc) {
	target := strings.TrimSpace(q.Get("target"))
	subID := fmt.Sprintf("bridge-%s-%d", agentID, reqID)
	ch := make(chan core.Message, 32)
	s.Subscribe(subID, agentID, func(msg core.Message) {
		if target != "" {
			if strings.HasPrefix(target, "#") && msg.Channel != normalizeChannel(target) {
				return
			}
			if !strings.HasPrefix(target, "#") && msg.Channel != "" {
				return
			}
		}
		select {
		case ch <- msg:
		default:
		}
	})
	defer s.Unsubscribe(subID)

	if err := send(proto.Frame{
		ID:      reqID,
		Kind:    proto.FrameResponse,
		Status:  http.StatusOK,
		Headers: map[string]string{"Content-Type": "text/event-stream", "Cache-Control": "no-cache"},
	}); err != nil {
		return
	}

	for {
		select {
		case <-ctx.Done():
			_ = send(proto.Frame{ID: reqID, Kind: proto.FrameClose})
			return
		case msg := <-ch:
			data, err := json.Marshal(msg)
			if err != nil {
				continue
			}
			if err := send(proto.Frame{
				ID:   reqID,
				Kind: proto.FrameEvent,
				Body: data,
			}); err != nil {
				return
			}
		}
	}
}

func writeBridgeJSON(send SendFrameFunc, reqID uint64, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		writeBridgeErr(send, reqID, http.StatusInternalServerError, err.Error())
		return
	}
	_ = send(proto.Frame{
		ID:      reqID,
		Kind:    proto.FrameResponse,
		Status:  status,
		Headers: map[string]string{"Content-Type": "application/json"},
		Body:    data,
	})
}

func writeBridgeErr(send SendFrameFunc, reqID uint64, status int, msg string) {
	data, _ := json.Marshal(map[string]string{"error": msg})
	_ = send(proto.Frame{
		ID:      reqID,
		Kind:    proto.FrameResponse,
		Status:  status,
		Headers: map[string]string{"Content-Type": "application/json"},
		Body:    data,
	})
}
