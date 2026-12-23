package trunk

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/protocol"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/topology"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type udpTestEnv struct {
	t      *testing.T
	store  *topology.Store
	server *Server
	addr   *net.UDPAddr
	clock  *testClock
	cancel context.CancelFunc
	done   chan struct{}

	n1, n2, n3 model.Endpoint
	gA, gB     model.Group
}

func startTestEnv(t *testing.T, withPatch bool, floorTimeout time.Duration) *udpTestEnv {
	t.Helper()
	store := topology.NewStore()
	n1, _ := store.CreateEndpoint(model.Endpoint{
		Node:         model.Node{Info: model.NodeInfo{Number: "001", Name: "N1"}},
		EndpointType: model.EndpointTypeDigital,
	})
	n2, _ := store.CreateEndpoint(model.Endpoint{
		Node:         model.Node{Info: model.NodeInfo{Number: "002", Name: "N2"}},
		EndpointType: model.EndpointTypeDigital,
	})
	n3, _ := store.CreateEndpoint(model.Endpoint{
		Node:         model.Node{Info: model.NodeInfo{Number: "003", Name: "N3"}},
		EndpointType: model.EndpointTypeDigital,
	})
	gA, _ := store.CreateGroup(model.Group{
		Node:      model.Node{Info: model.NodeInfo{Number: "100", Name: "A"}},
		GroupType: model.GroupTypeStatic,
		Members:   []model.NodeRef{{ID: n1.ID}, {ID: n2.ID}},
	})
	gB, _ := store.CreateGroup(model.Group{
		Node:      model.Node{Info: model.NodeInfo{Number: "200", Name: "B"}},
		GroupType: model.GroupTypeStatic,
		Members:   []model.NodeRef{{ID: n2.ID}, {ID: n3.ID}},
	})
	if withPatch {
		if _, err := store.CreateGroup(model.Group{
			Node:       model.Node{Info: model.NodeInfo{Number: "900", Name: "PatchAB"}},
			GroupType:  model.GroupTypeDynamic,
			MemberType: model.NodeTypeGroup,
			Members:    []model.NodeRef{{ID: gA.ID}, {ID: gB.ID}},
		}); err != nil {
			t.Fatalf("create patch: %v", err)
		}
	}

	clock := newTestClock()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := NewServer(store, Options{
		FloorTimeout:      floorTimeout,
		SweepInterval:     10 * time.Millisecond,
		RequireMembership: true,
		Logger:            logger,
		Now:               clock.Now,
	})

	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx, conn)
	}()

	env := &udpTestEnv{
		t:      t,
		store:  store,
		server: srv,
		addr:   conn.LocalAddr().(*net.UDPAddr),
		clock:  clock,
		cancel: cancel,
		done:   done,
		n1:     n1,
		n2:     n2,
		n3:     n3,
		gA:     gA,
		gB:     gB,
	}
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return env
}

func newTestClient(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("client listen udp: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func readPacket(t *testing.T, conn *net.UDPConn, timeout time.Duration) []byte {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, 2048)
	n, _, err := conn.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("expected UDP packet within %v: %v", timeout, err)
	}
	return buf[:n]
}

func expectNoPacket(t *testing.T, conn *net.UDPConn, wait time.Duration) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(wait))
	buf := make([]byte, 2048)
	n, _, err := conn.ReadFromUDP(buf)
	if err == nil {
		t.Fatalf("expected no UDP packet, but received %d bytes (type=%d)", n, buf[1])
	}
}

func makeAnnounce(streamID, reqID uint32, srcGroup, srcNode, tgtGroup model.UUID) protocol.AnnouncePacket {
	return protocol.AnnouncePacket{
		Header: protocol.CommonHeader{
			Version:    protocol.ProtocolVersion,
			PacketType: protocol.PacketTypeAnnounce,
			StreamID:   streamID,
		},
		RequestID: reqID,
		Source:    protocol.Address{GroupID: srcGroup, NodeID: srcNode},
		Target:    protocol.Address{GroupID: tgtGroup},
		CodecType: protocol.CodecG711ALaw,
	}
}

func makeAudio(streamID uint32, seq uint16, ts uint32, fill byte) protocol.AudioPacket {
	var p protocol.AudioPacket
	p.Header = protocol.CommonHeader{
		Version:    protocol.ProtocolVersion,
		PacketType: protocol.PacketTypeAudio,
		StreamID:   streamID,
	}
	p.Sequence = seq
	p.Timestamp = ts
	for i := range p.Payload {
		p.Payload[i] = fill
	}
	return p
}

func makeEnd(streamID uint32, lastSeq uint16) protocol.EndPacket {
	return protocol.EndPacket{
		Header: protocol.CommonHeader{
			Version:    protocol.ProtocolVersion,
			PacketType: protocol.PacketTypeEnd,
			StreamID:   streamID,
		},
		LastSequence: lastSeq,
	}
}

// Covers voice_sequence/normal.d2.
func TestNormalCallLifecycle(t *testing.T) {
	env := startTestEnv(t, false, 2000*time.Millisecond)

	c1 := newTestClient(t)
	c2 := newTestClient(t)
	if err := env.store.BindPeer(env.n2.ID, c2.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatalf("bind N2: %v", err)
	}

	// 1. N1 requests floor on group A (streamId = 0). N1's UDP addr is auto-bound.
	req := makeAnnounce(0, 7, env.gA.ID, env.n1.ID, env.gA.ID)
	_, _ = c1.WriteToUDP(req.Encode(), env.addr)

	grant, err := protocol.DecodeAnnounce(readPacket(t, c1, time.Second))
	if err != nil {
		t.Fatalf("decode grant: %v", err)
	}
	if grant.Header.StreamID == 0 {
		t.Fatalf("expected non-zero streamId grant")
	}
	streamID := grant.Header.StreamID

	// N2 receives initial ANNOUNCE with target = A.
	rxAnn, err := protocol.DecodeAnnounce(readPacket(t, c2, time.Second))
	if err != nil {
		t.Fatalf("decode N2 announce: %v", err)
	}
	if rxAnn.Header.StreamID != streamID || rxAnn.Target.GroupID != env.gA.ID || rxAnn.Source.NodeID != env.n1.ID {
		t.Fatalf("unexpected N2 announce: %+v", rxAnn)
	}

	// 2. N1 sends AUDIO seq=0 -> forwarded to N2, not echoed to N1.
	audio0 := makeAudio(streamID, 0, 0, 0x55)
	_, _ = c1.WriteToUDP(audio0.Encode(), env.addr)

	rxAudio, err := protocol.DecodeAudio(readPacket(t, c2, time.Second))
	if err != nil {
		t.Fatalf("decode N2 audio: %v", err)
	}
	if rxAudio != audio0 {
		t.Fatalf("forwarded AUDIO mismatch")
	}

	// 3. N1 sends periodic ANNOUNCE -> forwarded to N2, NO reply to N1.
	periodic := makeAnnounce(streamID, 7, env.gA.ID, env.n1.ID, env.gA.ID)
	_, _ = c1.WriteToUDP(periodic.Encode(), env.addr)

	rxPeriodic, err := protocol.DecodeAnnounce(readPacket(t, c2, time.Second))
	if err != nil {
		t.Fatalf("decode N2 periodic announce: %v", err)
	}
	if rxPeriodic.Header.StreamID != streamID || rxPeriodic.Target.GroupID != env.gA.ID {
		t.Fatalf("unexpected periodic announce: %+v", rxPeriodic)
	}
	expectNoPacket(t, c1, 80*time.Millisecond)

	// 4. N1 sends END -> forwarded to N2 and floor is released.
	endPkt := makeEnd(streamID, 0)
	_, _ = c1.WriteToUDP(endPkt.Encode(), env.addr)

	rxEnd, err := protocol.DecodeEnd(readPacket(t, c2, time.Second))
	if err != nil {
		t.Fatalf("decode N2 END: %v", err)
	}
	if rxEnd != endPkt {
		t.Fatalf("END mismatch: got %+v want %+v", rxEnd, endPkt)
	}
	if got := len(env.server.ActiveStreams()); got != 0 {
		t.Fatalf("expected 0 active streams after END, got %d", got)
	}
}

// Covers voice_sequence/denied.d2 and voice_protocol.md §8 case 1:
// Two groups in the same patch contend for floor; only one is granted, other receives streamId=0.
func TestDeniedFloorContentionInPatch(t *testing.T) {
	env := startTestEnv(t, true, 2000*time.Millisecond)

	c1 := newTestClient(t) // N1 in A
	c3 := newTestClient(t) // N3 in B

	_, _ = c1.WriteToUDP(makeAnnounce(0, 1, env.gA.ID, env.n1.ID, env.gA.ID).Encode(), env.addr)
	grant, err := protocol.DecodeAnnounce(readPacket(t, c1, time.Second))
	if err != nil || grant.Header.StreamID == 0 {
		t.Fatalf("expected N1 to acquire patch floor, err=%v grant=%+v", err, grant)
	}

	// N3 requests floor on B (patched with A) -> must be denied with streamId=0.
	_, _ = c3.WriteToUDP(makeAnnounce(0, 2, env.gB.ID, env.n3.ID, env.gB.ID).Encode(), env.addr)
	deny, err := protocol.DecodeAnnounce(readPacket(t, c3, time.Second))
	if err != nil {
		t.Fatalf("decode deny: %v", err)
	}
	if deny.Header.StreamID != 0 || deny.RequestID != 2 {
		t.Fatalf("expected denial with streamId=0 and reqId=2, got %+v", deny)
	}
}

// Covers voice_sequence/patch.d2 and voice_protocol.md §8 case 4:
// N1 talks on A (patched with B); N2 (in A & B) gets 2 ANNOUNCEs (A & B), 1 AUDIO, 1 END;
// N3 (in B) gets 1 ANNOUNCE (B), 1 AUDIO, 1 END.
func TestPatchAndMultiGroupDeduplication(t *testing.T) {
	env := startTestEnv(t, true, 2000*time.Millisecond)

	c1 := newTestClient(t)
	c2 := newTestClient(t)
	c3 := newTestClient(t)
	_ = env.store.BindPeer(env.n2.ID, c2.LocalAddr().(*net.UDPAddr))
	_ = env.store.BindPeer(env.n3.ID, c3.LocalAddr().(*net.UDPAddr))

	_, _ = c1.WriteToUDP(makeAnnounce(0, 10, env.gA.ID, env.n1.ID, env.gA.ID).Encode(), env.addr)
	grant, err := protocol.DecodeAnnounce(readPacket(t, c1, time.Second))
	if err != nil || grant.Header.StreamID == 0 {
		t.Fatalf("expected grant, got %+v err=%v", grant, err)
	}
	streamID := grant.Header.StreamID

	// N2 must receive exactly two ANNOUNCE packets: one with target A, one with target B.
	ann1, err := protocol.DecodeAnnounce(readPacket(t, c2, time.Second))
	if err != nil {
		t.Fatalf("N2 announce 1: %v", err)
	}
	ann2, err := protocol.DecodeAnnounce(readPacket(t, c2, time.Second))
	if err != nil {
		t.Fatalf("N2 announce 2: %v", err)
	}
	targets := map[model.UUID]bool{ann1.Target.GroupID: true, ann2.Target.GroupID: true}
	if !targets[env.gA.ID] || !targets[env.gB.ID] {
		t.Fatalf("expected N2 to receive targets A and B, got %+v and %+v", ann1.Target.GroupID, ann2.Target.GroupID)
	}
	if ann1.Source.GroupID != env.gA.ID || ann2.Source.GroupID != env.gA.ID {
		t.Fatalf("source.groupId must stay original group A")
	}

	// N3 must receive exactly one ANNOUNCE with target B.
	n3Ann, err := protocol.DecodeAnnounce(readPacket(t, c3, time.Second))
	if err != nil {
		t.Fatalf("N3 announce: %v", err)
	}
	if n3Ann.Target.GroupID != env.gB.ID || n3Ann.Source.NodeID != env.n1.ID {
		t.Fatalf("unexpected N3 announce: %+v", n3Ann)
	}
	expectNoPacket(t, c3, 50*time.Millisecond)

	// Send AUDIO: N2 receives ONLY ONE copy despite belonging to both A and B.
	audio := makeAudio(streamID, 0, 0, 0xAB)
	_, _ = c1.WriteToUDP(audio.Encode(), env.addr)

	rxN2, err := protocol.DecodeAudio(readPacket(t, c2, time.Second))
	if err != nil || rxN2 != audio {
		t.Fatalf("N2 audio mismatch: %v", err)
	}
	expectNoPacket(t, c2, 60*time.Millisecond)

	rxN3, err := protocol.DecodeAudio(readPacket(t, c3, time.Second))
	if err != nil || rxN3 != audio {
		t.Fatalf("N3 audio mismatch: %v", err)
	}

	// Send END: N2 and N3 each receive ONLY ONE END.
	endPkt := makeEnd(streamID, 0)
	_, _ = c1.WriteToUDP(endPkt.Encode(), env.addr)

	if got, err := protocol.DecodeEnd(readPacket(t, c2, time.Second)); err != nil || got != endPkt {
		t.Fatalf("N2 END mismatch: %v", err)
	}
	expectNoPacket(t, c2, 60*time.Millisecond)

	if got, err := protocol.DecodeEnd(readPacket(t, c3, time.Second)); err != nil || got != endPkt {
		t.Fatalf("N3 END mismatch: %v", err)
	}
}

// Covers voice_protocol.md §8 case 2:
// Continuous valid AUDIO keeps floor alive even when periodic ANNOUNCE is not sent.
func TestAudioRefreshesFloorWithoutPeriodicAnnounce(t *testing.T) {
	env := startTestEnv(t, false, 500*time.Millisecond)

	c1 := newTestClient(t)
	c2 := newTestClient(t)

	_, _ = c1.WriteToUDP(makeAnnounce(0, 1, env.gA.ID, env.n1.ID, env.gA.ID).Encode(), env.addr)
	grant, err := protocol.DecodeAnnounce(readPacket(t, c1, time.Second))
	if err != nil || grant.Header.StreamID == 0 {
		t.Fatalf("expected grant")
	}

	// Advance 300ms (<500ms), send AUDIO -> refreshes timer.
	env.clock.Advance(300 * time.Millisecond)
	_, _ = c1.WriteToUDP(makeAudio(grant.Header.StreamID, 0, 0, 0x11).Encode(), env.addr)
	time.Sleep(30 * time.Millisecond)

	// Advance another 300ms (total 600ms > 500ms since start, but 300ms since last AUDIO).
	env.clock.Advance(300 * time.Millisecond)
	env.server.Sweep(env.clock.Now())

	// N2 tries to take floor -> must STILL be denied because N1's AUDIO kept floor alive.
	_, _ = c2.WriteToUDP(makeAnnounce(0, 2, env.gA.ID, env.n2.ID, env.gA.ID).Encode(), env.addr)
	deny, err := protocol.DecodeAnnounce(readPacket(t, c2, time.Second))
	if err != nil || deny.Header.StreamID != 0 {
		t.Fatalf("expected floor still held by N1, got %+v err=%v", deny, err)
	}
}

// Covers voice_sequence/late_entry.d2:
// N3 binds its UDP address mid-stream and receives periodic ANNOUNCE + subsequent AUDIO.
func TestLateEntryReceiver(t *testing.T) {
	env := startTestEnv(t, true, 2000*time.Millisecond)

	c1 := newTestClient(t)
	c3 := newTestClient(t)

	_, _ = c1.WriteToUDP(makeAnnounce(0, 1, env.gA.ID, env.n1.ID, env.gA.ID).Encode(), env.addr)
	grant, err := protocol.DecodeAnnounce(readPacket(t, c1, time.Second))
	if err != nil || grant.Header.StreamID == 0 {
		t.Fatalf("expected grant")
	}

	// N3 joins mid-stream by registering its UDP socket.
	if err := env.store.BindPeer(env.n3.ID, c3.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatalf("bind late-entry N3: %v", err)
	}

	// N1 sends AUDIO seq=24 -> N3 receives it (client would discard before ANNOUNCE).
	_, _ = c1.WriteToUDP(makeAudio(grant.Header.StreamID, 24, 480, 0x24).Encode(), env.addr)
	rx24, err := protocol.DecodeAudio(readPacket(t, c3, time.Second))
	if err != nil || rx24.Sequence != 24 {
		t.Fatalf("expected seq 24 on late-entry N3, got %+v err=%v", rx24, err)
	}

	// N1 sends periodic ANNOUNCE -> N3 establishes state.
	_, _ = c1.WriteToUDP(makeAnnounce(grant.Header.StreamID, 1, env.gA.ID, env.n1.ID, env.gA.ID).Encode(), env.addr)
	rxAnn, err := protocol.DecodeAnnounce(readPacket(t, c3, time.Second))
	if err != nil || rxAnn.Header.StreamID != grant.Header.StreamID || rxAnn.Target.GroupID != env.gB.ID {
		t.Fatalf("expected periodic announce for N3 target B, got %+v err=%v", rxAnn, err)
	}

	// N1 sends AUDIO seq=25 -> N3 receives playable audio.
	_, _ = c1.WriteToUDP(makeAudio(grant.Header.StreamID, 25, 500, 0x25).Encode(), env.addr)
	rx25, err := protocol.DecodeAudio(readPacket(t, c3, time.Second))
	if err != nil || rx25.Sequence != 25 {
		t.Fatalf("expected seq 25 on late-entry N3, got %+v err=%v", rx25, err)
	}
}

// Covers voice_sequence/timeout.d2 and voice_protocol.md §8 case 7:
// Lost END causes server to release floor after floorTimeout.
func TestFloorTimeoutOnLostEnd(t *testing.T) {
	env := startTestEnv(t, false, 500*time.Millisecond)

	c1 := newTestClient(t)
	c2 := newTestClient(t)

	_, _ = c1.WriteToUDP(makeAnnounce(0, 1, env.gA.ID, env.n1.ID, env.gA.ID).Encode(), env.addr)
	grant1, err := protocol.DecodeAnnounce(readPacket(t, c1, time.Second))
	if err != nil || grant1.Header.StreamID == 0 {
		t.Fatalf("expected grant1")
	}

	// Simulate lost END and advance beyond floorTimeout.
	env.clock.Advance(600 * time.Millisecond)
	env.server.Sweep(env.clock.Now())

	if len(env.server.ActiveStreams()) != 0 {
		t.Fatalf("expected active stream to be swept on timeout")
	}

	// N2 can now acquire floor on group A.
	_, _ = c2.WriteToUDP(makeAnnounce(0, 2, env.gA.ID, env.n2.ID, env.gA.ID).Encode(), env.addr)
	grant2, err := protocol.DecodeAnnounce(readPacket(t, c2, time.Second))
	if err != nil || grant2.Header.StreamID == 0 || grant2.Header.StreamID == grant1.Header.StreamID {
		t.Fatalf("expected new streamId grant for N2 after timeout, got %+v err=%v", grant2, err)
	}
}

// Covers requestId idempotency when initial grant reply is lost, and spoofing resistance.
func TestRequestRetryIdempotencyAndSpoofResistance(t *testing.T) {
	env := startTestEnv(t, false, 2000*time.Millisecond)

	c1 := newTestClient(t)
	c2 := newTestClient(t)
	_ = env.store.BindPeer(env.n2.ID, c2.LocalAddr().(*net.UDPAddr))

	// First request with requestId=99.
	req := makeAnnounce(0, 99, env.gA.ID, env.n1.ID, env.gA.ID)
	_, _ = c1.WriteToUDP(req.Encode(), env.addr)
	grant1, err := protocol.DecodeAnnounce(readPacket(t, c1, time.Second))
	if err != nil || grant1.Header.StreamID == 0 {
		t.Fatalf("expected initial grant")
	}
	// Drain initial receiver announce on c2.
	_, _ = protocol.DecodeAnnounce(readPacket(t, c2, time.Second))

	// Retry with same requestId=99 -> must return same streamId.
	_, _ = c1.WriteToUDP(req.Encode(), env.addr)
	grant2, err := protocol.DecodeAnnounce(readPacket(t, c1, time.Second))
	if err != nil || grant2.Header.StreamID != grant1.Header.StreamID {
		t.Fatalf("expected idempotent streamId %d, got %+v err=%v", grant1.Header.StreamID, grant2, err)
	}

	// Spoofer (c2) tries to inject AUDIO or END using N1's streamId -> must be ignored!
	_, _ = c2.WriteToUDP(makeAudio(grant1.Header.StreamID, 1, 20, 0xFF).Encode(), env.addr)
	_, _ = c2.WriteToUDP(makeEnd(grant1.Header.StreamID, 1).Encode(), env.addr)
	time.Sleep(40 * time.Millisecond)

	if len(env.server.ActiveStreams()) != 1 {
		t.Fatalf("unauthorized END must not release active floor")
	}
}
