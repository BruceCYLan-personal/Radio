package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/topology"
)

// Config defines server listen addresses, timers, and optional initial topology.
type Config struct {
	UDPAddr           string           `json:"udpAddr"`
	HTTPAddr          string           `json:"httpAddr"`
	FloorTimeoutMs    int              `json:"floorTimeoutMs"`
	SweepIntervalMs   int              `json:"sweepIntervalMs"`
	RequireMembership *bool            `json:"requireMembership,omitempty"`
	Endpoints         []EndpointConfig `json:"endpoints,omitempty"`
	Groups            []GroupConfig    `json:"groups,omitempty"`
	Patches           []PatchConfig    `json:"patches,omitempty"`
	PeerBindings      []PeerConfig     `json:"peerBindings,omitempty"`
}

type EndpointConfig struct {
	ID           model.UUID         `json:"_id"`
	Number       string             `json:"number"`
	Name         string             `json:"name"`
	EndpointType model.EndpointType `json:"endpointType"`
}

type GroupConfig struct {
	ID         model.UUID      `json:"_id"`
	Number     string          `json:"number"`
	Name       string          `json:"name"`
	GroupType  model.GroupType `json:"groupType"`
	MemberType model.NodeType  `json:"memberType,omitempty"`
	Members    []model.UUID    `json:"members"`
	TTLMs      int64           `json:"ttlMs,omitempty"`
}

type PatchConfig struct {
	ID      model.UUID   `json:"_id"`
	Number  string       `json:"number"`
	Name    string       `json:"name"`
	Members []model.UUID `json:"members"`
	TTLMs   int64        `json:"ttlMs,omitempty"`
}

type PeerConfig struct {
	NodeID  model.UUID `json:"nodeId"`
	UDPAddr string     `json:"udpAddr"`
}

// Default returns baseline configuration matching Document/voice_protocol.md §7.
func Default() Config {
	req := true
	return Config{
		UDPAddr:           ":5000",
		HTTPAddr:          ":8080",
		FloorTimeoutMs:    2000,
		SweepIntervalMs:   100,
		RequireMembership: &req,
	}
}

// Load reads a JSON config file and merges defaults for omitted fields.
func Load(path string) (Config, error) {
	cfg := Default()
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config %q: %w", path, err)
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return cfg, fmt.Errorf("parse config %q: %w", path, err)
	}
	if cfg.UDPAddr == "" {
		cfg.UDPAddr = ":5000"
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = ":8080"
	}
	if cfg.FloorTimeoutMs <= 0 {
		cfg.FloorTimeoutMs = 2000
	}
	if cfg.SweepIntervalMs <= 0 {
		cfg.SweepIntervalMs = 100
	}
	if cfg.RequireMembership == nil {
		req := true
		cfg.RequireMembership = &req
	}
	return cfg, nil
}

// ShouldRequireMembership reports whether PTT requests require group membership.
func (c Config) ShouldRequireMembership() bool {
	if c.RequireMembership == nil {
		return true
	}
	return *c.RequireMembership
}

// FloorTimeout returns the configured floor inactivity timeout.
func (c Config) FloorTimeout() time.Duration {
	if c.FloorTimeoutMs <= 0 {
		return 2000 * time.Millisecond
	}
	return time.Duration(c.FloorTimeoutMs) * time.Millisecond
}

// SweepInterval returns the periodic expiration sweep interval.
func (c Config) SweepInterval() time.Duration {
	if c.SweepIntervalMs <= 0 {
		return 100 * time.Millisecond
	}
	return time.Duration(c.SweepIntervalMs) * time.Millisecond
}

// ApplyToStore populates a topology Store with initial endpoints, groups, patches, and peer bindings.
func (c Config) ApplyToStore(store *topology.Store) error {
	now := time.Now().UTC()

	for _, epCfg := range c.Endpoints {
		ep := model.Endpoint{
			Node: model.Node{
				ID:   epCfg.ID,
				Type: model.NodeTypeEndpoint,
				Info: model.NodeInfo{
					Number: epCfg.Number,
					Name:   epCfg.Name,
				},
			},
			EndpointType: epCfg.EndpointType,
		}
		if _, err := store.CreateEndpoint(ep); err != nil {
			return fmt.Errorf("create endpoint %q: %w", epCfg.Number, err)
		}
	}

	for _, gCfg := range c.Groups {
		refs := make([]model.NodeRef, len(gCfg.Members))
		for i, id := range gCfg.Members {
			refs[i] = model.NodeRef{ID: id}
		}
		var expiresAt *time.Time
		if gCfg.TTLMs > 0 {
			t := now.Add(time.Duration(gCfg.TTLMs) * time.Millisecond)
			expiresAt = &t
		}
		gt := gCfg.GroupType
		if gt == "" {
			gt = model.GroupTypeStatic
		}
		g := model.Group{
			Node: model.Node{
				ID:   gCfg.ID,
				Type: model.NodeTypeGroup,
				Info: model.NodeInfo{
					Number: gCfg.Number,
					Name:   gCfg.Name,
				},
			},
			GroupType:  gt,
			MemberType: gCfg.MemberType,
			Members:    refs,
			ExpiresAt:  expiresAt,
		}
		if _, err := store.CreateGroup(g); err != nil {
			return fmt.Errorf("create group %q: %w", gCfg.Number, err)
		}
	}

	for _, pCfg := range c.Patches {
		refs := make([]model.NodeRef, len(pCfg.Members))
		for i, id := range pCfg.Members {
			refs[i] = model.NodeRef{ID: id}
		}
		var expiresAt *time.Time
		if pCfg.TTLMs > 0 {
			t := now.Add(time.Duration(pCfg.TTLMs) * time.Millisecond)
			expiresAt = &t
		}
		p := model.Group{
			Node: model.Node{
				ID:   pCfg.ID,
				Type: model.NodeTypeGroup,
				Info: model.NodeInfo{
					Number: pCfg.Number,
					Name:   pCfg.Name,
				},
			},
			GroupType:  model.GroupTypeDynamic,
			MemberType: model.NodeTypeGroup,
			Members:    refs,
			ExpiresAt:  expiresAt,
		}
		if _, err := store.CreateGroup(p); err != nil {
			return fmt.Errorf("create patch %q: %w", pCfg.Number, err)
		}
	}

	for _, pb := range c.PeerBindings {
		udpAddr, err := net.ResolveUDPAddr("udp", pb.UDPAddr)
		if err != nil {
			return fmt.Errorf("resolve peer UDP addr %q for %s: %w", pb.UDPAddr, pb.NodeID, err)
		}
		if err := store.BindPeer(pb.NodeID, udpAddr); err != nil {
			return fmt.Errorf("bind peer %s: %w", pb.NodeID, err)
		}
	}

	return nil
}
