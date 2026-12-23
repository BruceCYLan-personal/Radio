package model

import (
	"fmt"
	"time"
)

// NodeType classifies a Node as an ENDPOINT or GROUP (data_structures.d2).
type NodeType string

const (
	NodeTypeEndpoint NodeType = "ENDPOINT"
	NodeTypeGroup    NodeType = "GROUP"
)

func (t NodeType) Valid() bool {
	return t == NodeTypeEndpoint || t == NodeTypeGroup
}

// EndpointType classifies an Endpoint as DIGITAL (0) or ANALOG (1) (data_structures.d2).
type EndpointType string

const (
	EndpointTypeDigital EndpointType = "DIGITAL"
	EndpointTypeAnalog  EndpointType = "ANALOG"
)

func (t EndpointType) Valid() bool {
	return t == EndpointTypeDigital || t == EndpointTypeAnalog
}

// Code returns the numeric enum value defined in data_structures.d2.
func (t EndpointType) Code() uint8 {
	if t == EndpointTypeAnalog {
		return 1
	}
	return 0
}

// GroupType classifies a Group as STATIC or DYNAMIC (data_structures.d2).
type GroupType string

const (
	GroupTypeStatic  GroupType = "STATIC"
	GroupTypeDynamic GroupType = "DYNAMIC"
)

func (t GroupType) Valid() bool {
	return t == GroupTypeStatic || t == GroupTypeDynamic
}

// NodeInfo holds the mutable call number (string preserving leading zeros) and display name.
type NodeInfo struct {
	Number string `json:"number"`
	Name   string `json:"name"`
}

// NodeRef references another Node solely by immutable UUID.
type NodeRef struct {
	ID UUID `json:"_id"`
}

// Node is the base domain entity shared by Endpoint and Group.
type Node struct {
	ID   UUID     `json:"_id"`
	Type NodeType `json:"type"`
	Info NodeInfo `json:"info"`
}

// Endpoint is a leaf communication node (digital device or analog radio channel).
type Endpoint struct {
	Node
	EndpointType EndpointType `json:"endpointType"`
}

// Group represents a STATIC group, a temporary DYNAMIC/ENDPOINT group, or a DYNAMIC/GROUP patch.
type Group struct {
	Node
	GroupType  GroupType  `json:"groupType"`
	MemberType NodeType   `json:"memberType,omitempty"` // Only for DYNAMIC groups
	Members    []NodeRef  `json:"members"`
	ExpiresAt  *time.Time `json:"expiresAt,omitempty"` // Optional auto-expiration for dynamic groups/patches
}

// IsPatch reports whether this group is a GROUP / DYNAMIC / GROUP patch.
func (g Group) IsPatch() bool {
	return g.GroupType == GroupTypeDynamic && g.MemberType == NodeTypeGroup
}

// IsDynamicEndpointGroup reports whether this group is a GROUP / DYNAMIC / ENDPOINT temporary group.
func (g Group) IsDynamicEndpointGroup() bool {
	return g.GroupType == GroupTypeDynamic && g.MemberType == NodeTypeEndpoint
}

// Clone returns a deep copy of the Group so callers cannot mutate store internals.
func (g Group) Clone() Group {
	cp := g
	if g.Members != nil {
		cp.Members = make([]NodeRef, len(g.Members))
		copy(cp.Members, g.Members)
	}
	if g.ExpiresAt != nil {
		t := *g.ExpiresAt
		cp.ExpiresAt = &t
	}
	return cp
}

// PeerBinding maps an endpoint UUID to its current UDP socket address.
type PeerBinding struct {
	NodeID    UUID      `json:"nodeId"`
	UDPAddr   string    `json:"udpAddr"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// Actor identifies who performs a management operation (group_rules.md: endpoints cannot dissolve dynamic groups).
type Actor string

const (
	ActorManager  Actor = "MANAGER"
	ActorEndpoint Actor = "ENDPOINT"
)

// ValidateNodeInfo ensures a node's number is non-empty.
func ValidateNodeInfo(info NodeInfo) error {
	if info.Number == "" {
		return fmt.Errorf("node number is required")
	}
	return nil
}
