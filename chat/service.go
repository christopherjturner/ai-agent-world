package chat

import (
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"ai-agent-world/bus"
	"ai-agent-world/core"
	"ai-agent-world/store"
)

const (
	DefaultChannel         = "general"
	AdminAgentID           = core.AgentID("admin")
	AdminDisplayName       = "Admin"
	maxChannels            = 32
	maxBodyRunes           = 4000
	maxStoredMessages      = 1000
	defaultDuplicateWindow = 3 * time.Minute
)

var (
	channelNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
	mentionRe     = regexp.MustCompile(`@([a-zA-Z0-9][a-zA-Z0-9_-]{0,31})`)
)

// Options configures a chat Service.
type Options struct {
	Bus                 *bus.Bus
	ContainerRatePerMin int
	ToolRatePerMin      int
	DuplicateWindow     time.Duration // 0 defaults to 3m; < 0 disables duplicate suppression
	MaxMessages         int
	ClockNow            func() time.Time
}

// Listener receives live chat messages routed to an agent (or channel it joined).
type Listener func(core.Message)

type listenerEntry struct {
	id      string
	agentID core.AgentID
	fn      Listener
}

// Service is the host-owned canonical messaging store for channels, DMs, and presence.
type Service struct {
	bus            *bus.Bus
	ratePerMin     int
	toolRatePerMin int
	dupWindow      time.Duration
	maxMessages    int
	now            func() time.Time

	mu              sync.Mutex
	nextMsgID       int64
	agents          map[core.AgentID]core.AgentState
	channels        map[string]*core.Channel
	messages        []core.Message
	cursors         map[core.AgentID]int64
	rateBuckets     map[core.AgentID][]time.Time
	toolRateBuckets map[core.AgentID][]time.Time
	listeners       []listenerEntry
}

// NewService constructs a chat Service with the #general channel pre-created.
func NewService(opts Options) *Service {
	maxMsgs := opts.MaxMessages
	if maxMsgs <= 0 {
		maxMsgs = maxStoredMessages
	}
	nowFn := opts.ClockNow
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	dupWindow := opts.DuplicateWindow
	if dupWindow == 0 {
		dupWindow = defaultDuplicateWindow
	}
	s := &Service{
		bus:             opts.Bus,
		ratePerMin:      opts.ContainerRatePerMin,
		toolRatePerMin:  opts.ToolRatePerMin,
		dupWindow:       dupWindow,
		maxMessages:     maxMsgs,
		now:             nowFn,
		nextMsgID:       1,
		agents:          make(map[core.AgentID]core.AgentState),
		channels:        make(map[string]*core.Channel),
		cursors:         make(map[core.AgentID]int64),
		rateBuckets:     make(map[core.AgentID][]time.Time),
		toolRateBuckets: make(map[core.AgentID][]time.Time),
	}
	s.channels[DefaultChannel] = &core.Channel{
		Name:      DefaultChannel,
		Topic:     "Shared town square for everyone in this world.",
		CreatedBy: AdminAgentID,
		CreatedAt: nowFn(),
	}
	return s
}

// Restore loads persisted channels, messages, and unread cursors.
func (s *Service) Restore(snap store.ChatSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if snap.NextMessageID > s.nextMsgID {
		s.nextMsgID = snap.NextMessageID
	}
	if len(snap.Channels) > 0 {
		s.channels = make(map[string]*core.Channel, len(snap.Channels))
		for _, ch := range snap.Channels {
			cp := ch
			cp.Members = append([]core.AgentID(nil), ch.Members...)
			s.channels[cp.Name] = &cp
		}
	}
	if _, ok := s.channels[DefaultChannel]; !ok {
		s.channels[DefaultChannel] = &core.Channel{
			Name:      DefaultChannel,
			Topic:     "Shared town square for everyone in this world.",
			CreatedBy: AdminAgentID,
			CreatedAt: s.now(),
		}
	}
	if len(snap.Messages) > 0 {
		s.messages = append([]core.Message(nil), snap.Messages...)
		for _, m := range s.messages {
			if m.ID >= s.nextMsgID {
				s.nextMsgID = m.ID + 1
			}
		}
	}
	for id, cur := range snap.Cursors {
		s.cursors[id] = cur
	}
}

// Snapshot returns a serializable copy of channels, messages, and cursors.
func (s *Service) Snapshot() store.ChatSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	chans := make([]core.Channel, 0, len(s.channels))
	for _, ch := range s.channels {
		cp := *ch
		cp.Members = append([]core.AgentID(nil), ch.Members...)
		chans = append(chans, cp)
	}
	sort.Slice(chans, func(i, j int) bool { return chans[i].Name < chans[j].Name })

	msgs := make([]core.Message, len(s.messages))
	copy(msgs, s.messages)

	cursors := make(map[core.AgentID]int64, len(s.cursors))
	for id, cur := range s.cursors {
		cursors[id] = cur
	}
	return store.ChatSnapshot{
		NextMessageID: s.nextMsgID,
		Channels:      chans,
		Messages:      msgs,
		Cursors:       cursors,
	}
}

// Subscribe registers a live message listener for agentID (e.g. Runner wakeups or wmsg watch).
func (s *Service) Subscribe(subID string, agentID core.AgentID, fn Listener) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.listeners {
		if s.listeners[i].id == subID {
			s.listeners[i] = listenerEntry{id: subID, agentID: agentID, fn: fn}
			return
		}
	}
	s.listeners = append(s.listeners, listenerEntry{id: subID, agentID: agentID, fn: fn})
}

// Unsubscribe removes a listener by subID.
func (s *Service) Unsubscribe(subID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listeners = slices.DeleteFunc(s.listeners, func(e listenerEntry) bool { return e.id == subID })
}

// RegisterAgent records an agent in presence and auto-joins it to #general.
func (s *Service) RegisterAgent(st core.AgentState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.agents[st.ID] = st
	if ch, ok := s.channels[DefaultChannel]; ok {
		if !slices.Contains(ch.Members, st.ID) {
			ch.Members = append(ch.Members, st.ID)
		}
	}
}

// UpdateAgent refreshes an agent's presence metadata.
func (s *Service) UpdateAgent(st core.AgentState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.agents[st.ID] = st
}

// PruneAgents removes non-admin agent IDs not in activeIDs from presence, channel membership, and cursors.
// Historical chat messages are preserved.
func (s *Service) PruneAgents(activeIDs []core.AgentID) {
	keep := make(map[core.AgentID]struct{}, len(activeIDs))
	for _, id := range activeIDs {
		keep[id] = struct{}{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.agents {
		if id == AdminAgentID {
			continue
		}
		if _, ok := keep[id]; !ok {
			delete(s.agents, id)
		}
	}
	for id := range s.cursors {
		if id == AdminAgentID {
			continue
		}
		if _, ok := keep[id]; !ok {
			delete(s.cursors, id)
		}
	}
	for _, ch := range s.channels {
		ch.Members = slices.DeleteFunc(ch.Members, func(m core.AgentID) bool {
			if m == AdminAgentID {
				return false
			}
			_, ok := keep[m]
			return !ok
		})
	}
}

// ListAgents returns sorted presence snapshots including each agent's joined channels.
func (s *Service) ListAgents() []core.AgentState {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]core.AgentState, 0, len(s.agents))
	for _, a := range s.agents {
		cp := a
		cp.Channels = s.agentChannelsLocked(a.ID)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *Service) agentChannelsLocked(id core.AgentID) []string {
	var chans []string
	for name, ch := range s.channels {
		if slices.Contains(ch.Members, id) {
			chans = append(chans, name)
		}
	}
	sort.Strings(chans)
	return chans
}

// ListChannels returns all channels sorted by name.
func (s *Service) ListChannels() []core.Channel {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]core.Channel, 0, len(s.channels))
	for _, ch := range s.channels {
		cp := *ch
		cp.Members = append([]core.AgentID(nil), ch.Members...)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// CreateChannel creates a new public channel and joins creatorID to it.
func (s *Service) CreateChannel(creatorID core.AgentID, rawName, topic string) (core.Channel, error) {
	name := normalizeChannel(rawName)
	if !channelNameRe.MatchString(name) {
		return core.Channel{}, fmt.Errorf("invalid channel name %q (use lowercase letters, digits, -, _)", rawName)
	}
	topic = strings.TrimSpace(topic)
	if utf8.RuneCountInString(topic) > 200 {
		topic = string([]rune(topic)[:200])
	}

	s.mu.Lock()
	if _, exists := s.channels[name]; exists {
		ch := *s.channels[name]
		ch.Members = append([]core.AgentID(nil), ch.Members...)
		s.mu.Unlock()
		return ch, nil
	}
	if len(s.channels) >= maxChannels {
		s.mu.Unlock()
		return core.Channel{}, fmt.Errorf("channel limit reached (%d)", maxChannels)
	}
	ch := &core.Channel{
		Name:      name,
		Topic:     topic,
		CreatedBy: creatorID,
		CreatedAt: s.now(),
	}
	if creatorID != "" && creatorID != AdminAgentID {
		ch.Members = []core.AgentID{creatorID}
	}
	s.channels[name] = ch
	actorName := s.displayNameLocked(creatorID)
	cp := *ch
	cp.Members = append([]core.AgentID(nil), ch.Members...)
	s.mu.Unlock()

	if s.bus != nil {
		s.bus.Publish(core.Event{
			Type:      core.EventChannelChange,
			ActorID:   creatorID,
			ActorName: actorName,
			Scope:     core.ScopeGlobal,
			Summary:   fmt.Sprintf("%s created channel #%s", actorName, name),
			Data:      map[string]any{"action": "create", "channel": name, "topic": topic},
		})
	}
	return cp, nil
}

// JoinChannel adds agentID to channel rawName.
func (s *Service) JoinChannel(agentID core.AgentID, rawName string) (core.Channel, error) {
	name := normalizeChannel(rawName)
	s.mu.Lock()
	ch, ok := s.channels[name]
	if !ok {
		s.mu.Unlock()
		return core.Channel{}, fmt.Errorf("channel #%s does not exist", name)
	}
	joined := false
	if !slices.Contains(ch.Members, agentID) {
		ch.Members = append(ch.Members, agentID)
		joined = true
	}
	actorName := s.displayNameLocked(agentID)
	cp := *ch
	cp.Members = append([]core.AgentID(nil), ch.Members...)
	s.mu.Unlock()

	if joined && s.bus != nil {
		s.bus.Publish(core.Event{
			Type:      core.EventChannelChange,
			ActorID:   agentID,
			ActorName: actorName,
			Scope:     core.ScopeGlobal,
			Summary:   fmt.Sprintf("%s joined #%s", actorName, name),
			Data:      map[string]any{"action": "join", "channel": name},
		})
	}
	return cp, nil
}

// LeaveChannel removes agentID from channel rawName.
func (s *Service) LeaveChannel(agentID core.AgentID, rawName string) error {
	name := normalizeChannel(rawName)
	s.mu.Lock()
	ch, ok := s.channels[name]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("channel #%s does not exist", name)
	}
	before := len(ch.Members)
	ch.Members = slices.DeleteFunc(ch.Members, func(m core.AgentID) bool { return m == agentID })
	left := len(ch.Members) != before
	actorName := s.displayNameLocked(agentID)
	s.mu.Unlock()

	if left && s.bus != nil {
		s.bus.Publish(core.Event{
			Type:      core.EventChannelChange,
			ActorID:   agentID,
			ActorName: actorName,
			Scope:     core.ScopeGlobal,
			Summary:   fmt.Sprintf("%s left #%s", actorName, name),
			Data:      map[string]any{"action": "leave", "channel": name},
		})
	}
	return nil
}

// Send posts a message to a #channel or directly to an @agent / agent name / hostname.
func (s *Service) Send(fromID core.AgentID, target, body string, source core.MessageSource) (core.Message, error) {
	body = strings.TrimSpace(body)
	if body == "" {
		return core.Message{}, fmt.Errorf("message body must not be empty")
	}
	if utf8.RuneCountInString(body) > maxBodyRunes {
		return core.Message{}, fmt.Errorf("message body exceeds %d characters", maxBodyRunes)
	}
	target = strings.TrimSpace(target)
	if target == "" {
		return core.Message{}, fmt.Errorf("message target is required (e.g. #general or @peer)")
	}
	if source == "" {
		source = core.SourceTool
	}

	now := s.now()
	s.mu.Lock()

	fromName := s.displayNameLocked(fromID)
	msg := core.Message{
		ID:       s.nextMsgID,
		Time:     now,
		FromID:   fromID,
		FromName: fromName,
		Body:     body,
		Mentions: extractMentions(body),
		Source:   source,
	}

	var recipients []core.AgentID
	var scope core.EventScope
	var summary string
	var destLabel string
	var destChannel string
	var destPeer core.AgentID

	if strings.HasPrefix(target, "#") {
		chName := normalizeChannel(target)
		if _, ok := s.channels[chName]; !ok {
			s.mu.Unlock()
			return core.Message{}, fmt.Errorf("channel #%s does not exist", chName)
		}
		destChannel = chName
		destLabel = "#" + chName
	} else {
		peer, ok := s.resolveAgentLocked(target)
		if !ok {
			s.mu.Unlock()
			return core.Message{}, fmt.Errorf("unknown recipient %q", target)
		}
		destPeer = peer.ID
		destLabel = "@" + peer.Hostname
		if destLabel == "@" {
			destLabel = peer.Name
		}
	}

	if fromID != AdminAgentID && s.dupWindow > 0 {
		if s.isDuplicateLocked(fromID, destChannel, destPeer, body, now) {
			s.mu.Unlock()
			return core.Message{}, fmt.Errorf("duplicate message blocked: you already sent this exact message to %s recently; do something else or call wait()", destLabel)
		}
	}

	if fromID != AdminAgentID {
		switch source {
		case core.SourceContainer:
			if s.ratePerMin > 0 {
				if err := s.checkBucketLocked(s.rateBuckets, fromID, s.ratePerMin, now, "rate limit exceeded (%d messages/minute from container)"); err != nil {
					s.mu.Unlock()
					return core.Message{}, err
				}
			}
		case core.SourceTool:
			if s.toolRatePerMin > 0 {
				if err := s.checkBucketLocked(s.toolRateBuckets, fromID, s.toolRatePerMin, now, "chat rate limit exceeded (%d messages/minute); call wait() before sending more messages"); err != nil {
					s.mu.Unlock()
					return core.Message{}, err
				}
			}
		}
	}

	if destChannel != "" {
		ch := s.channels[destChannel]
		if fromID != AdminAgentID && !slices.Contains(ch.Members, fromID) {
			ch.Members = append(ch.Members, fromID)
		}
		msg.Channel = destChannel
		scope = core.ScopeChannel
		recipients = append(recipients, ch.Members...)
		// Also include explicitly mentioned agents even if not joined.
		for _, m := range msg.Mentions {
			if targetAgent, ok := s.resolveAgentLocked(m); ok && !slices.Contains(recipients, targetAgent.ID) {
				recipients = append(recipients, targetAgent.ID)
			}
		}
		summary = fmt.Sprintf("[#%s] %s: %s", destChannel, fromName, truncateRunes(body, 140))
	} else {
		peer := s.agents[destPeer]
		msg.ToID = peer.ID
		msg.ToName = peer.Name
		scope = core.ScopePrivate
		recipients = []core.AgentID{peer.ID}
		if fromID != peer.ID && fromID != AdminAgentID {
			recipients = append(recipients, fromID)
		}
		summary = fmt.Sprintf("[DM %s -> %s] %s", fromName, peer.Name, truncateRunes(body, 140))
	}

	s.nextMsgID++
	s.messages = append(s.messages, msg)
	if len(s.messages) > s.maxMessages {
		drop := len(s.messages) - s.maxMessages
		s.messages = append([]core.Message(nil), s.messages[drop:]...)
	}

	var notify []Listener
	for _, l := range s.listeners {
		if l.agentID == fromID {
			continue
		}
		if msg.Channel != "" {
			if slices.Contains(recipients, l.agentID) {
				notify = append(notify, l.fn)
			}
		} else if msg.ToID == l.agentID {
			notify = append(notify, l.fn)
		}
	}
	s.mu.Unlock()

	if s.bus != nil {
		s.bus.Publish(core.Event{
			Type:       core.EventChatMessage,
			ActorID:    fromID,
			ActorName:  fromName,
			Scope:      scope,
			Recipients: recipients,
			Summary:    summary,
			Data: map[string]any{
				"message_id": msg.ID,
				"channel":    msg.Channel,
				"to_id":      msg.ToID,
				"to_name":    msg.ToName,
				"body":       msg.Body,
				"mentions":   msg.Mentions,
				"source":     msg.Source,
			},
		})
	}
	for _, fn := range notify {
		fn(msg)
	}
	return msg, nil
}

// SendAdminAnnounce posts an admin announcement into a channel (default #general).
func (s *Service) SendAdminAnnounce(channel, body string) (core.Message, error) {
	ch := strings.TrimSpace(channel)
	if ch == "" {
		ch = "#" + DefaultChannel
	}
	if !strings.HasPrefix(ch, "#") {
		ch = "#" + ch
	}
	return s.Send(AdminAgentID, ch, body, core.SourceAdmin)
}

// Read returns messages visible to viewerID, optionally filtered by target (#channel or @agent).
// If viewerID == AdminAgentID, all messages (including all DMs) are visible.
func (s *Service) Read(viewerID core.AgentID, target string, sinceID int64, limit int) []core.Message {
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	target = strings.TrimSpace(target)

	s.mu.Lock()
	defer s.mu.Unlock()

	var filterChannel string
	var filterPeer core.AgentID
	if strings.HasPrefix(target, "#") {
		filterChannel = normalizeChannel(target)
	} else if target != "" {
		if peer, ok := s.resolveAgentLocked(target); ok {
			filterPeer = peer.ID
		} else {
			return nil
		}
	}

	var matched []core.Message
	for _, m := range s.messages {
		if m.ID <= sinceID {
			continue
		}
		if !s.visibleLocked(viewerID, m) {
			continue
		}
		if filterChannel != "" && m.Channel != filterChannel {
			continue
		}
		if filterPeer != "" {
			isDMWithPeer := m.Channel == "" && (m.FromID == filterPeer || m.ToID == filterPeer)
			if viewerID != AdminAgentID {
				isDMWithPeer = m.Channel == "" &&
					((m.FromID == viewerID && m.ToID == filterPeer) || (m.FromID == filterPeer && m.ToID == viewerID))
			}
			if !isDMWithPeer {
				continue
			}
		}
		matched = append(matched, m)
	}
	if len(matched) > limit {
		matched = matched[len(matched)-limit:]
	}
	return matched
}

// DrainUnread returns messages visible to agentID newer than its cursor (excluding its own sent messages)
// and advances its cursor.
func (s *Service) DrainUnread(agentID core.AgentID) []core.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	cursor := s.cursors[agentID]
	var unread []core.Message
	maxID := cursor
	for _, m := range s.messages {
		if m.ID <= cursor {
			continue
		}
		if m.ID > maxID {
			maxID = m.ID
		}
		if m.FromID == agentID {
			continue
		}
		if s.visibleLocked(agentID, m) {
			unread = append(unread, m)
		}
	}
	s.cursors[agentID] = maxID
	return unread
}

// MentionsAgent reports whether msg explicitly @mentions agent's ID, name, or hostname.
func (s *Service) MentionsAgent(agentID core.AgentID, msg core.Message) bool {
	if len(msg.Mentions) == 0 {
		return false
	}
	s.mu.Lock()
	a, ok := s.agents[agentID]
	s.mu.Unlock()
	if !ok {
		return false
	}
	for _, m := range msg.Mentions {
		if strings.EqualFold(m, string(a.ID)) ||
			strings.EqualFold(m, a.Hostname) ||
			strings.EqualFold(m, a.Name) ||
			strings.EqualFold(m, a.Slot) {
			return true
		}
	}
	return false
}

func (s *Service) visibleLocked(viewerID core.AgentID, m core.Message) bool {
	if viewerID == AdminAgentID {
		return true
	}
	if m.Channel != "" {
		ch, ok := s.channels[m.Channel]
		if !ok {
			return false
		}
		if slices.Contains(ch.Members, viewerID) {
			return true
		}
		// Allow reading a channel message that explicitly mentions the viewer.
		if a, ok := s.agents[viewerID]; ok {
			for _, ment := range m.Mentions {
				if strings.EqualFold(ment, string(a.ID)) ||
					strings.EqualFold(ment, a.Hostname) ||
					strings.EqualFold(ment, a.Name) ||
					strings.EqualFold(ment, a.Slot) {
					return true
				}
			}
		}
		return false
	}
	return m.FromID == viewerID || m.ToID == viewerID
}

func (s *Service) resolveAgentLocked(ref string) (core.AgentState, bool) {
	ref = strings.TrimPrefix(strings.TrimSpace(ref), "@")
	if ref == "" {
		return core.AgentState{}, false
	}
	if a, ok := s.agents[core.AgentID(ref)]; ok {
		return a, true
	}
	lower := strings.ToLower(ref)
	for _, a := range s.agents {
		if strings.ToLower(string(a.ID)) == lower ||
			strings.ToLower(a.Hostname) == lower ||
			strings.ToLower(a.Slot) == lower ||
			strings.ToLower(a.Name) == lower {
			return a, true
		}
	}
	return core.AgentState{}, false
}

func (s *Service) displayNameLocked(id core.AgentID) string {
	if id == AdminAgentID {
		return AdminDisplayName
	}
	if a, ok := s.agents[id]; ok && strings.TrimSpace(a.Name) != "" {
		return a.Name
	}
	return string(id)
}

func (s *Service) checkBucketLocked(buckets map[core.AgentID][]time.Time, agentID core.AgentID, limit int, now time.Time, errFmt string) error {
	cutoff := now.Add(-time.Minute)
	bucket := buckets[agentID]
	kept := bucket[:0]
	for _, ts := range bucket {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= limit {
		buckets[agentID] = kept
		return fmt.Errorf(errFmt, limit)
	}
	buckets[agentID] = append(kept, now)
	return nil
}

func (s *Service) isDuplicateLocked(fromID core.AgentID, destChannel string, destPeer core.AgentID, body string, now time.Time) bool {
	cutoff := now.Add(-s.dupWindow)
	norm := normalizeBody(body)
	for i := len(s.messages) - 1; i >= 0; i-- {
		m := s.messages[i]
		if !m.Time.After(cutoff) {
			break
		}
		if m.FromID != fromID {
			continue
		}
		if destChannel != "" {
			if m.Channel != destChannel {
				continue
			}
		} else if m.Channel != "" || m.ToID != destPeer {
			continue
		}
		if normalizeBody(m.Body) == norm {
			return true
		}
	}
	return false
}

func normalizeBody(s string) string {
	return strings.ToLower(strings.Join(strings.Fields(s), " "))
}

func normalizeChannel(raw string) string {
	return strings.ToLower(strings.TrimPrefix(strings.TrimSpace(raw), "#"))
}

func extractMentions(body string) []string {
	matches := mentionRe.FindAllStringSubmatch(body, -1)
	if len(matches) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(matches))
	var out []string
	for _, m := range matches {
		name := strings.ToLower(m[1])
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}
