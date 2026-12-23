package trunk

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/protocol"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/topology"
)

// Options configures the UDP trunking engine.
type Options struct {
	FloorTimeout      time.Duration
	SweepInterval     time.Duration
	RequireMembership bool
	Logger            *slog.Logger
	Now               func() time.Time
}

// StreamInfo is a read-only view of an active voice stream for observability.
type StreamInfo struct {
	StreamID         uint32     `json:"streamId"`
	FloorGroupID     model.UUID `json:"floorGroupId"`
	RequestedGroupID model.UUID `json:"requestedGroupId"`
	SpeakerNodeID    model.UUID `json:"speakerNodeId"`
	SpeakerAddr      string     `json:"speakerAddr"`
	RequestID        uint32     `json:"requestId"`
	RadioID          uint32     `json:"radioId"`
	CodecType        uint8      `json:"codecType"`
	StartedAt        time.Time  `json:"startedAt"`
	LastActivity     time.Time  `json:"lastActivity"`
	AudioPackets     uint64     `json:"audioPackets"`
}

type activeStream struct {
	StreamID         uint32
	FloorGroupID     model.UUID
	RequestedGroupID model.UUID
	SpeakerNodeID    model.UUID
	SpeakerAddr      *net.UDPAddr
	RequestID        uint32
	Source           protocol.Address
	CodecType        uint8
	StartedAt        time.Time
	LastActivity     time.Time
	AudioPackets     uint64
	LastSequence     uint16
}

// Server handles UDP voice floor arbitration, periodic announcements, and audio forwarding.
type Server struct {
	store             *topology.Store
	floorTimeout      time.Duration
	sweepInterval     time.Duration
	requireMembership bool
	logger            *slog.Logger
	nowFn             func() time.Time

	connMu sync.RWMutex
	conn   *net.UDPConn

	mu             sync.Mutex
	nextStreamID   uint32
	streamsByID    map[uint32]*activeStream
	streamsByFloor map[model.UUID]*activeStream
}

// NewServer constructs a Trunking Server backed by the given topology Store.
func NewServer(store *topology.Store, opts Options) *Server {
	floorTimeout := opts.FloorTimeout
	if floorTimeout <= 0 {
		floorTimeout = 2000 * time.Millisecond
	}
	sweepInterval := opts.SweepInterval
	if sweepInterval <= 0 {
		sweepInterval = 100 * time.Millisecond
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &Server{
		store:             store,
		floorTimeout:      floorTimeout,
		sweepInterval:     sweepInterval,
		requireMembership: opts.RequireMembership,
		logger:            logger,
		nowFn:             nowFn,
		nextStreamID:      1,
		streamsByID:       make(map[uint32]*activeStream),
		streamsByFloor:    make(map[model.UUID]*activeStream),
	}
}

// ListenAndServe binds a UDP socket on addr and serves until ctx is cancelled.
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return err
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, conn)
}

// Serve runs the UDP read loop and background timeout sweeper on an existing UDPConn.
func (s *Server) Serve(ctx context.Context, conn *net.UDPConn) error {
	s.connMu.Lock()
	s.conn = conn
	s.connMu.Unlock()

	defer func() {
		_ = conn.Close()
		s.connMu.Lock()
		if s.conn == conn {
			s.conn = nil
		}
		s.connMu.Unlock()
	}()

	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		ticker := time.NewTicker(s.sweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.Sweep(s.nowFn())
			}
		}
	}()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	buf := make([]byte, 2048)
	for {
		n, remote, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				<-sweepDone
				return nil
			}
			s.logger.Warn("udp read error", "err", err)
			continue
		}
		pktCopy := make([]byte, n)
		copy(pktCopy, buf[:n])
		s.HandlePacket(pktCopy, remote)
	}
}

// Addr returns the bound UDP local address, or nil if not serving.
func (s *Server) Addr() net.Addr {
	s.connMu.RLock()
	defer s.connMu.RUnlock()
	if s.conn == nil {
		return nil
	}
	return s.conn.LocalAddr()
}

// ActiveStreams returns a snapshot of all currently active streams.
func (s *Server) ActiveStreams() []StreamInfo {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]StreamInfo, 0, len(s.streamsByID))
	for _, st := range s.streamsByID {
		out = append(out, StreamInfo{
			StreamID:         st.StreamID,
			FloorGroupID:     st.FloorGroupID,
			RequestedGroupID: st.RequestedGroupID,
			SpeakerNodeID:    st.SpeakerNodeID,
			SpeakerAddr:      st.SpeakerAddr.String(),
			RequestID:        st.RequestID,
			RadioID:          st.Source.RadioID,
			CodecType:        st.CodecType,
			StartedAt:        st.StartedAt,
			LastActivity:     st.LastActivity,
			AudioPackets:     st.AudioPackets,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StreamID < out[j].StreamID })
	return out
}

// TerminateFloor forcefully ends any active stream on floorGroupID and notifies receivers with END.
func (s *Server) TerminateFloor(floorGroupID model.UUID) bool {
	s.mu.Lock()
	st, ok := s.streamsByFloor[floorGroupID]
	if !ok {
		s.mu.Unlock()
		return false
	}
	delete(s.streamsByFloor, floorGroupID)
	delete(s.streamsByID, st.StreamID)
	streamID := st.StreamID
	speakerID := st.SpeakerNodeID
	lastSeq := st.LastSequence
	s.mu.Unlock()

	if plan, err := s.store.ResolveActiveRecipients(floorGroupID, speakerID); err == nil {
		endRaw := protocol.EndPacket{
			Header: protocol.CommonHeader{
				Version:    protocol.ProtocolVersion,
				PacketType: protocol.PacketTypeEnd,
				StreamID:   streamID,
			},
			LastSequence: lastSeq,
		}.Encode()
		s.forwardUnique(plan.Recipients, endRaw)
	}
	s.logger.Info("terminated active floor", "floorGroupId", floorGroupID, "streamId", streamID)
	return true
}

// Sweep expires timed-out voice floors and expired dynamic groups/patches.
func (s *Server) Sweep(now time.Time) {
	// 1. Expire inactive streams (per voice_sequence/timeout.d2: release floor without synthesizing END).
	s.mu.Lock()
	for id, st := range s.streamsByID {
		if now.Sub(st.LastActivity) > s.floorTimeout {
			delete(s.streamsByID, id)
			delete(s.streamsByFloor, st.FloorGroupID)
			s.logger.Info("floor timed out",
				"streamId", st.StreamID,
				"floorGroupId", st.FloorGroupID,
				"speakerNodeId", st.SpeakerNodeID,
			)
		}
	}
	s.mu.Unlock()

	// 2. Expire dynamic groups/patches whose TTL has elapsed.
	expiredGroups := s.store.ExpireDynamicGroups(now)
	for _, gid := range expiredGroups {
		s.mu.Lock()
		if st, ok := s.streamsByFloor[gid]; ok {
			delete(s.streamsByFloor, gid)
			delete(s.streamsByID, st.StreamID)
			s.logger.Info("released floor for expired dynamic group",
				"groupId", gid,
				"streamId", st.StreamID,
			)
		}
		s.mu.Unlock()
	}
}

// HandlePacket processes a single incoming UDP voice packet.
func (s *Server) HandlePacket(raw []byte, remote *net.UDPAddr) {
	hdr, err := protocol.DecodeHeader(raw)
	if err != nil {
		s.logger.Debug("dropped invalid packet header", "from", remote, "len", len(raw), "err", err)
		return
	}

	switch hdr.PacketType {
	case protocol.PacketTypeAnnounce:
		pkt, err := protocol.DecodeAnnounce(raw)
		if err != nil {
			s.logger.Debug("dropped invalid ANNOUNCE", "from", remote, "err", err)
			return
		}
		if pkt.Header.StreamID == 0 {
			s.handleFloorRequest(pkt, remote)
		} else {
			s.handlePeriodicAnnounce(pkt, remote)
		}

	case protocol.PacketTypeAudio:
		pkt, err := protocol.DecodeAudio(raw)
		if err != nil {
			s.logger.Debug("dropped invalid AUDIO", "from", remote, "err", err)
			return
		}
		s.handleAudio(pkt, raw, remote)

	case protocol.PacketTypeEnd:
		pkt, err := protocol.DecodeEnd(raw)
		if err != nil {
			s.logger.Debug("dropped invalid END", "from", remote, "err", err)
			return
		}
		s.handleEnd(pkt, raw, remote)
	}
}

func (s *Server) handleFloorRequest(pkt protocol.AnnouncePacket, remote *net.UDPAddr) {
	// Auto-bind speaker UDP address without login verification.
	if !pkt.Source.NodeID.IsZero() {
		_ = s.store.BindPeer(pkt.Source.NodeID, remote)
	}

	targetGroupID := pkt.Target.GroupID
	if targetGroupID.IsZero() {
		targetGroupID = pkt.Source.GroupID
	}
	source := pkt.Source
	if source.GroupID.IsZero() {
		source.GroupID = targetGroupID
	}

	plan, err := s.store.ResolveRoute(targetGroupID, pkt.Source.NodeID, s.requireMembership)
	if err != nil {
		s.logger.Debug("floor request rejected by topology",
			"speaker", pkt.Source.NodeID,
			"targetGroup", targetGroupID,
			"err", err,
		)
		s.sendDeny(pkt, remote)
		return
	}

	now := s.nowFn()
	s.mu.Lock()
	if existing, occupied := s.streamsByFloor[plan.FloorGroupID]; occupied {
		if now.Sub(existing.LastActivity) > s.floorTimeout {
			delete(s.streamsByID, existing.StreamID)
			delete(s.streamsByFloor, plan.FloorGroupID)
		} else if existing.SpeakerNodeID == pkt.Source.NodeID && pkt.RequestID != 0 && existing.RequestID == pkt.RequestID {
			// Idempotent retry when the initial grant reply was lost over UDP.
			existing.SpeakerAddr = copyUDPAddr(remote)
			existing.LastActivity = now
			streamID := existing.StreamID
			s.mu.Unlock()

			grant := pkt
			grant.Header.Version = protocol.ProtocolVersion
			grant.Header.PacketType = protocol.PacketTypeAnnounce
			grant.Header.StreamID = streamID
			s.sendUDP(remote, grant.Encode())
			return
		} else {
			s.mu.Unlock()
			s.logger.Debug("floor request denied (occupied)",
				"floorGroupId", plan.FloorGroupID,
				"requester", pkt.Source.NodeID,
				"holder", existing.SpeakerNodeID,
			)
			s.sendDeny(pkt, remote)
			return
		}
	}

	streamID := s.allocStreamIDLocked()
	st := &activeStream{
		StreamID:         streamID,
		FloorGroupID:     plan.FloorGroupID,
		RequestedGroupID: targetGroupID,
		SpeakerNodeID:    pkt.Source.NodeID,
		SpeakerAddr:      copyUDPAddr(remote),
		RequestID:        pkt.RequestID,
		Source:           source,
		CodecType:        pkt.CodecType,
		StartedAt:        now,
		LastActivity:     now,
	}
	s.streamsByID[streamID] = st
	s.streamsByFloor[plan.FloorGroupID] = st
	s.mu.Unlock()

	s.logger.Info("floor granted",
		"streamId", streamID,
		"floorGroupId", plan.FloorGroupID,
		"targetGroupId", targetGroupID,
		"speakerNodeId", pkt.Source.NodeID,
		"recipients", len(plan.Recipients),
	)

	// 1. Reply to speaker with assigned non-zero streamId.
	grant := pkt
	grant.Header.Version = protocol.ProtocolVersion
	grant.Header.PacketType = protocol.PacketTypeAnnounce
	grant.Header.StreamID = streamID
	grant.Source = source
	s.sendUDP(remote, grant.Encode())

	// 2. Broadcast per-target ANNOUNCE to receivers.
	s.broadcastAnnounce(plan.Recipients, streamID, pkt.RequestID, source, pkt.CodecType)
}

func (s *Server) handlePeriodicAnnounce(pkt protocol.AnnouncePacket, remote *net.UDPAddr) {
	now := s.nowFn()

	s.mu.Lock()
	st, ok := s.streamsByID[pkt.Header.StreamID]
	if !ok {
		s.mu.Unlock()
		return
	}
	if now.Sub(st.LastActivity) > s.floorTimeout {
		delete(s.streamsByID, st.StreamID)
		delete(s.streamsByFloor, st.FloorGroupID)
		s.mu.Unlock()
		return
	}
	if pkt.Source.NodeID != st.SpeakerNodeID || !sameUDPAddr(remote, st.SpeakerAddr) {
		s.mu.Unlock()
		s.logger.Debug("dropped unauthorized periodic ANNOUNCE",
			"streamId", pkt.Header.StreamID,
			"from", remote,
			"sourceNode", pkt.Source.NodeID,
		)
		return
	}

	st.LastActivity = now
	floorGroupID := st.FloorGroupID
	speakerNodeID := st.SpeakerNodeID
	source := st.Source
	requestID := st.RequestID
	codecType := st.CodecType
	streamID := st.StreamID
	s.mu.Unlock()

	// Do NOT reply to speaker; forward per-target ANNOUNCE to current receivers (supports late entry).
	plan, err := s.store.ResolveActiveRecipients(floorGroupID, speakerNodeID)
	if err != nil {
		return
	}
	s.broadcastAnnounce(plan.Recipients, streamID, requestID, source, codecType)
}

func (s *Server) handleAudio(pkt protocol.AudioPacket, raw []byte, remote *net.UDPAddr) {
	if pkt.Header.StreamID == 0 {
		return
	}
	now := s.nowFn()

	s.mu.Lock()
	st, ok := s.streamsByID[pkt.Header.StreamID]
	if !ok {
		s.mu.Unlock()
		return
	}
	if now.Sub(st.LastActivity) > s.floorTimeout {
		delete(s.streamsByID, st.StreamID)
		delete(s.streamsByFloor, st.FloorGroupID)
		s.mu.Unlock()
		return
	}
	if !sameUDPAddr(remote, st.SpeakerAddr) {
		s.mu.Unlock()
		s.logger.Debug("dropped unauthorized AUDIO",
			"streamId", pkt.Header.StreamID,
			"from", remote,
		)
		return
	}

	st.LastActivity = now
	st.AudioPackets++
	st.LastSequence = pkt.Sequence
	floorGroupID := st.FloorGroupID
	speakerNodeID := st.SpeakerNodeID
	s.mu.Unlock()

	plan, err := s.store.ResolveActiveRecipients(floorGroupID, speakerNodeID)
	if err != nil {
		return
	}
	s.forwardUnique(plan.Recipients, raw)
}

func (s *Server) handleEnd(pkt protocol.EndPacket, raw []byte, remote *net.UDPAddr) {
	if pkt.Header.StreamID == 0 {
		return
	}

	s.mu.Lock()
	st, ok := s.streamsByID[pkt.Header.StreamID]
	if !ok {
		s.mu.Unlock()
		return
	}
	if !sameUDPAddr(remote, st.SpeakerAddr) {
		s.mu.Unlock()
		s.logger.Debug("dropped unauthorized END",
			"streamId", pkt.Header.StreamID,
			"from", remote,
		)
		return
	}

	delete(s.streamsByID, st.StreamID)
	delete(s.streamsByFloor, st.FloorGroupID)
	floorGroupID := st.FloorGroupID
	speakerNodeID := st.SpeakerNodeID
	streamID := st.StreamID
	s.mu.Unlock()

	s.logger.Info("floor released by END",
		"streamId", streamID,
		"floorGroupId", floorGroupID,
		"speakerNodeId", speakerNodeID,
		"lastSequence", pkt.LastSequence,
	)

	plan, err := s.store.ResolveActiveRecipients(floorGroupID, speakerNodeID)
	if err != nil {
		return
	}
	s.forwardUnique(plan.Recipients, raw)
}

func (s *Server) sendDeny(req protocol.AnnouncePacket, remote *net.UDPAddr) {
	deny := req
	deny.Header.Version = protocol.ProtocolVersion
	deny.Header.PacketType = protocol.PacketTypeAnnounce
	deny.Header.StreamID = 0
	s.sendUDP(remote, deny.Encode())
}

func (s *Server) broadcastAnnounce(recipients []topology.RecipientRoute, streamID, requestID uint32, source protocol.Address, codecType uint8) {
	for _, rec := range recipients {
		if rec.UDPAddr == nil {
			continue
		}
		for _, tgID := range rec.TargetGroups {
			fwd := protocol.AnnouncePacket{
				Header: protocol.CommonHeader{
					Version:    protocol.ProtocolVersion,
					PacketType: protocol.PacketTypeAnnounce,
					StreamID:   streamID,
				},
				RequestID: requestID,
				Source:    source,
				Target: protocol.Address{
					GroupID: tgID,
				},
				CodecType: codecType,
			}
			s.sendUDP(rec.UDPAddr, fwd.Encode())
		}
	}
}

func (s *Server) forwardUnique(recipients []topology.RecipientRoute, raw []byte) {
	for _, rec := range recipients {
		if rec.UDPAddr == nil {
			continue
		}
		s.sendUDP(rec.UDPAddr, raw)
	}
}

func (s *Server) sendUDP(addr *net.UDPAddr, payload []byte) {
	if addr == nil {
		return
	}
	s.connMu.RLock()
	conn := s.conn
	s.connMu.RUnlock()
	if conn == nil {
		return
	}
	if _, err := conn.WriteToUDP(payload, addr); err != nil {
		s.logger.Debug("udp write error", "to", addr, "err", err)
	}
}

func (s *Server) allocStreamIDLocked() uint32 {
	for {
		id := s.nextStreamID
		s.nextStreamID++
		if id == 0 {
			continue
		}
		if _, inUse := s.streamsByID[id]; !inUse {
			return id
		}
	}
}

func copyUDPAddr(a *net.UDPAddr) *net.UDPAddr {
	if a == nil {
		return nil
	}
	return &net.UDPAddr{
		IP:   append(net.IP(nil), a.IP...),
		Port: a.Port,
		Zone: a.Zone,
	}
}

func sameUDPAddr(a, b *net.UDPAddr) bool {
	if a == nil || b == nil {
		return false
	}
	return a.Port == b.Port && a.Zone == b.Zone && a.IP.Equal(b.IP)
}
