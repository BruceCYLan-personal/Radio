package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
)

// Wire format constants derived from Document/voice_packet.md (big-endian, unpadded).
const (
	ProtocolVersion uint8 = 1

	PacketTypeAnnounce uint8 = 1
	PacketTypeAudio    uint8 = 2
	PacketTypeEnd      uint8 = 3

	CodecG711ALaw uint8 = 1

	HeaderSize       = 6
	AddressSize      = 36
	G711PayloadSize  = 160
	AnnounceSize     = 83
	AudioG711Size    = 172
	EndSize          = 8
)

var (
	ErrPacketTooShort     = errors.New("packet too short")
	ErrUnsupportedVersion = errors.New("unsupported protocol version")
	ErrUnknownPacketType  = errors.New("unknown packet type")
	ErrInvalidPacketSize  = errors.New("invalid packet length")
	ErrUnsupportedCodec   = errors.New("unsupported codec type")
)

// CommonHeader is the 6-byte header shared by ANNOUNCE, AUDIO, and END packets.
type CommonHeader struct {
	Version    uint8
	PacketType uint8
	StreamID   uint32
}

// Address is the 36-byte three-layer identifier [groupId, nodeId, radioId].
type Address struct {
	GroupID model.UUID
	NodeID  model.UUID
	RadioID uint32
}

// AnnouncePacket (83 bytes) is used for floor request, grant/deny reply, and periodic announcements.
type AnnouncePacket struct {
	Header    CommonHeader
	RequestID uint32
	Source    Address
	Target    Address
	CodecType uint8
}

// AudioPacket (172 bytes for G.711 A-law) carries 20 ms of encoded voice payload.
type AudioPacket struct {
	Header    CommonHeader
	Sequence  uint16
	Timestamp uint32
	Payload   [G711PayloadSize]byte
}

// EndPacket (8 bytes) terminates a voice stream.
type EndPacket struct {
	Header       CommonHeader
	LastSequence uint16
}

// DecodeHeader parses and validates the 6-byte CommonHeader.
func DecodeHeader(buf []byte) (CommonHeader, error) {
	if len(buf) < HeaderSize {
		return CommonHeader{}, fmt.Errorf("%w: got %d bytes, need at least %d", ErrPacketTooShort, len(buf), HeaderSize)
	}
	h := CommonHeader{
		Version:    buf[0],
		PacketType: buf[1],
		StreamID:   binary.BigEndian.Uint32(buf[2:6]),
	}
	if h.Version != ProtocolVersion {
		return CommonHeader{}, fmt.Errorf("%w: %d", ErrUnsupportedVersion, h.Version)
	}
	switch h.PacketType {
	case PacketTypeAnnounce, PacketTypeAudio, PacketTypeEnd:
		return h, nil
	default:
		return CommonHeader{}, fmt.Errorf("%w: %d", ErrUnknownPacketType, h.PacketType)
	}
}

func encodeHeader(dst []byte, h CommonHeader) {
	dst[0] = h.Version
	dst[1] = h.PacketType
	binary.BigEndian.PutUint32(dst[2:6], h.StreamID)
}

func encodeAddress(dst []byte, a Address) {
	copy(dst[0:16], a.GroupID[:])
	copy(dst[16:32], a.NodeID[:])
	binary.BigEndian.PutUint32(dst[32:36], a.RadioID)
}

func decodeAddress(src []byte) Address {
	var a Address
	copy(a.GroupID[:], src[0:16])
	copy(a.NodeID[:], src[16:32])
	a.RadioID = binary.BigEndian.Uint32(src[32:36])
	return a
}

// Encode serializes AnnouncePacket into its 83-byte wire representation.
func (p AnnouncePacket) Encode() []byte {
	buf := make([]byte, AnnounceSize)
	h := p.Header
	if h.Version == 0 {
		h.Version = ProtocolVersion
	}
	h.PacketType = PacketTypeAnnounce
	encodeHeader(buf[0:6], h)
	binary.BigEndian.PutUint32(buf[6:10], p.RequestID)
	encodeAddress(buf[10:46], p.Source)
	encodeAddress(buf[46:82], p.Target)
	buf[82] = p.CodecType
	return buf
}

// DecodeAnnounce parses an 83-byte ANNOUNCE packet.
func DecodeAnnounce(buf []byte) (AnnouncePacket, error) {
	h, err := DecodeHeader(buf)
	if err != nil {
		return AnnouncePacket{}, err
	}
	if h.PacketType != PacketTypeAnnounce {
		return AnnouncePacket{}, fmt.Errorf("%w: expected ANNOUNCE (%d), got %d", ErrUnknownPacketType, PacketTypeAnnounce, h.PacketType)
	}
	if len(buf) != AnnounceSize {
		return AnnouncePacket{}, fmt.Errorf("%w: ANNOUNCE must be %d bytes, got %d", ErrInvalidPacketSize, AnnounceSize, len(buf))
	}
	p := AnnouncePacket{
		Header:    h,
		RequestID: binary.BigEndian.Uint32(buf[6:10]),
		Source:    decodeAddress(buf[10:46]),
		Target:    decodeAddress(buf[46:82]),
		CodecType: buf[82],
	}
	if p.CodecType != CodecG711ALaw {
		return AnnouncePacket{}, fmt.Errorf("%w: %d", ErrUnsupportedCodec, p.CodecType)
	}
	return p, nil
}

// Encode serializes AudioPacket into its 172-byte wire representation.
func (p AudioPacket) Encode() []byte {
	buf := make([]byte, AudioG711Size)
	h := p.Header
	if h.Version == 0 {
		h.Version = ProtocolVersion
	}
	h.PacketType = PacketTypeAudio
	encodeHeader(buf[0:6], h)
	binary.BigEndian.PutUint16(buf[6:8], p.Sequence)
	binary.BigEndian.PutUint32(buf[8:12], p.Timestamp)
	copy(buf[12:172], p.Payload[:])
	return buf
}

// DecodeAudio parses a 172-byte G.711 A-law AUDIO packet.
func DecodeAudio(buf []byte) (AudioPacket, error) {
	h, err := DecodeHeader(buf)
	if err != nil {
		return AudioPacket{}, err
	}
	if h.PacketType != PacketTypeAudio {
		return AudioPacket{}, fmt.Errorf("%w: expected AUDIO (%d), got %d", ErrUnknownPacketType, PacketTypeAudio, h.PacketType)
	}
	if len(buf) != AudioG711Size {
		return AudioPacket{}, fmt.Errorf("%w: AUDIO must be %d bytes, got %d", ErrInvalidPacketSize, AudioG711Size, len(buf))
	}
	p := AudioPacket{
		Header:    h,
		Sequence:  binary.BigEndian.Uint16(buf[6:8]),
		Timestamp: binary.BigEndian.Uint32(buf[8:12]),
	}
	copy(p.Payload[:], buf[12:172])
	return p, nil
}

// Encode serializes EndPacket into its 8-byte wire representation.
func (p EndPacket) Encode() []byte {
	buf := make([]byte, EndSize)
	h := p.Header
	if h.Version == 0 {
		h.Version = ProtocolVersion
	}
	h.PacketType = PacketTypeEnd
	encodeHeader(buf[0:6], h)
	binary.BigEndian.PutUint16(buf[6:8], p.LastSequence)
	return buf
}

// DecodeEnd parses an 8-byte END packet.
func DecodeEnd(buf []byte) (EndPacket, error) {
	h, err := DecodeHeader(buf)
	if err != nil {
		return EndPacket{}, err
	}
	if h.PacketType != PacketTypeEnd {
		return EndPacket{}, fmt.Errorf("%w: expected END (%d), got %d", ErrUnknownPacketType, PacketTypeEnd, h.PacketType)
	}
	if len(buf) != EndSize {
		return EndPacket{}, fmt.Errorf("%w: END must be %d bytes, got %d", ErrInvalidPacketSize, EndSize, len(buf))
	}
	return EndPacket{
		Header:       h,
		LastSequence: binary.BigEndian.Uint16(buf[6:8]),
	}, nil
}
