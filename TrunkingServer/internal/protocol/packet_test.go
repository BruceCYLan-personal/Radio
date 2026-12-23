package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
)

func TestAnnounceEncodeDecodeAndOffsets(t *testing.T) {
	srcGroup := model.MustParseUUID("10000000-0000-4000-8000-00000000000a")
	srcNode := model.MustParseUUID("00000000-0000-4000-8000-000000000001")
	tgtGroup := model.MustParseUUID("10000000-0000-4000-8000-00000000000b")

	orig := AnnouncePacket{
		Header: CommonHeader{
			Version:    ProtocolVersion,
			PacketType: PacketTypeAnnounce,
			StreamID:   101,
		},
		RequestID: 0x11223344,
		Source: Address{
			GroupID: srcGroup,
			NodeID:  srcNode,
			RadioID: 42,
		},
		Target: Address{
			GroupID: tgtGroup,
			NodeID:  model.ZeroUUID,
			RadioID: 0,
		},
		CodecType: CodecG711ALaw,
	}

	raw := orig.Encode()
	if AnnounceSize != 83 || len(raw) != AnnounceSize {
		t.Fatalf("expected ANNOUNCE length 83, got %d", len(raw))
	}

	// Verify exact byte offsets per Document/voice_packet.md.
	if raw[0] != ProtocolVersion {
		t.Fatalf("offset 0 (version): got %d", raw[0])
	}
	if raw[1] != PacketTypeAnnounce {
		t.Fatalf("offset 1 (packetType): got %d", raw[1])
	}
	if got := binary.BigEndian.Uint32(raw[2:6]); got != 101 {
		t.Fatalf("offset 2..5 (streamId): got %d", got)
	}
	if got := binary.BigEndian.Uint32(raw[6:10]); got != 0x11223344 {
		t.Fatalf("offset 6..9 (requestId): got %x", got)
	}
	if !bytes.Equal(raw[10:26], srcGroup[:]) {
		t.Fatalf("offset 10..25 (source.groupId) mismatch")
	}
	if !bytes.Equal(raw[26:42], srcNode[:]) {
		t.Fatalf("offset 26..41 (source.nodeId) mismatch")
	}
	if got := binary.BigEndian.Uint32(raw[42:46]); got != 42 {
		t.Fatalf("offset 42..45 (source.radioId): got %d", got)
	}
	if !bytes.Equal(raw[46:62], tgtGroup[:]) {
		t.Fatalf("offset 46..61 (target.groupId) mismatch")
	}
	if !bytes.Equal(raw[62:78], model.ZeroUUID[:]) {
		t.Fatalf("offset 62..77 (target.nodeId) mismatch")
	}
	if got := binary.BigEndian.Uint32(raw[78:82]); got != 0 {
		t.Fatalf("offset 78..81 (target.radioId): got %d", got)
	}
	if raw[82] != CodecG711ALaw {
		t.Fatalf("offset 82 (codecType): got %d", raw[82])
	}

	decoded, err := DecodeAnnounce(raw)
	if err != nil {
		t.Fatalf("DecodeAnnounce failed: %v", err)
	}
	if decoded != orig {
		t.Fatalf("roundtrip mismatch:\ngot:  %+v\nwant: %+v", decoded, orig)
	}
}

func TestAudioEncodeDecodeAndOffsets(t *testing.T) {
	var payload [G711PayloadSize]byte
	for i := range payload {
		payload[i] = byte(i)
	}
	orig := AudioPacket{
		Header: CommonHeader{
			Version:    ProtocolVersion,
			PacketType: PacketTypeAudio,
			StreamID:   101,
		},
		Sequence:  25,
		Timestamp: 500,
		Payload:   payload,
	}

	raw := orig.Encode()
	if AudioG711Size != 172 || len(raw) != AudioG711Size {
		t.Fatalf("expected AUDIO length 172, got %d", len(raw))
	}
	if got := binary.BigEndian.Uint16(raw[6:8]); got != 25 {
		t.Fatalf("offset 6..7 (sequence): got %d", got)
	}
	if got := binary.BigEndian.Uint32(raw[8:12]); got != 500 {
		t.Fatalf("offset 8..11 (timestamp): got %d", got)
	}
	if !bytes.Equal(raw[12:172], payload[:]) {
		t.Fatalf("offset 12..171 (payload) mismatch")
	}

	decoded, err := DecodeAudio(raw)
	if err != nil {
		t.Fatalf("DecodeAudio failed: %v", err)
	}
	if decoded != orig {
		t.Fatalf("roundtrip mismatch")
	}
}

func TestEndEncodeDecodeAndOffsets(t *testing.T) {
	orig := EndPacket{
		Header: CommonHeader{
			Version:    ProtocolVersion,
			PacketType: PacketTypeEnd,
			StreamID:   101,
		},
		LastSequence: 65535,
	}

	raw := orig.Encode()
	if EndSize != 8 || len(raw) != EndSize {
		t.Fatalf("expected END length 8, got %d", len(raw))
	}
	if got := binary.BigEndian.Uint16(raw[6:8]); got != 65535 {
		t.Fatalf("offset 6..7 (lastSequence): got %d", got)
	}

	decoded, err := DecodeEnd(raw)
	if err != nil {
		t.Fatalf("DecodeEnd failed: %v", err)
	}
	if decoded != orig {
		t.Fatalf("roundtrip mismatch")
	}
}

func TestDecodeValidationErrors(t *testing.T) {
	if _, err := DecodeHeader([]byte{1, 1, 0}); !errors.Is(err, ErrPacketTooShort) {
		t.Fatalf("expected ErrPacketTooShort, got %v", err)
	}
	if _, err := DecodeHeader([]byte{99, PacketTypeEnd, 0, 0, 0, 1}); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("expected ErrUnsupportedVersion, got %v", err)
	}
	if _, err := DecodeHeader([]byte{ProtocolVersion, 99, 0, 0, 0, 1}); !errors.Is(err, ErrUnknownPacketType) {
		t.Fatalf("expected ErrUnknownPacketType, got %v", err)
	}
	if _, err := DecodeAnnounce(make([]byte, 82)); err == nil {
		t.Fatalf("expected error for truncated ANNOUNCE")
	}
	badCodec := AnnouncePacket{
		Header:    CommonHeader{Version: ProtocolVersion, PacketType: PacketTypeAnnounce, StreamID: 0},
		CodecType: 99,
	}.Encode()
	if _, err := DecodeAnnounce(badCodec); !errors.Is(err, ErrUnsupportedCodec) {
		t.Fatalf("expected ErrUnsupportedCodec, got %v", err)
	}
	badAudio := make([]byte, 100)
	badAudio[0] = ProtocolVersion
	badAudio[1] = PacketTypeAudio
	if _, err := DecodeAudio(badAudio); !errors.Is(err, ErrInvalidPacketSize) {
		t.Fatalf("expected ErrInvalidPacketSize for short AUDIO, got %v", err)
	}
	badEnd := []byte{ProtocolVersion, PacketTypeEnd, 0, 0, 0, 1, 0}
	if _, err := DecodeEnd(badEnd); !errors.Is(err, ErrInvalidPacketSize) {
		t.Fatalf("expected ErrInvalidPacketSize for short END, got %v", err)
	}
}
