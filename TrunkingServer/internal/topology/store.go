package topology

import (
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
)

var (
	ErrNotFound            = errors.New("node not found")
	ErrAlreadyExists       = errors.New("node ID already exists")
	ErrNumberInUse         = errors.New("call number already in use")
	ErrInvalidNode         = errors.New("invalid node definition")
	ErrInvalidMember       = errors.New("invalid group member")
	ErrInvalidPatch        = errors.New("invalid patch definition")
	ErrGroupAlreadyPatched = errors.New("static group already participates in an active patch")
	ErrGroupInActivePatch  = errors.New("cannot delete static group while in an active patch")
	ErrPermissionDenied    = errors.New("permission denied")
	ErrNotMember           = errors.New("speaker is not a member of target group")
)

// RecipientRoute describes a single unique receiver endpoint and every target group it matches.
type RecipientRoute struct {
	NodeID       model.UUID
	UDPAddr      *net.UDPAddr
	TargetGroups []model.UUID
}

// RoutePlan is the resolved floor and recipient routing table for a call.
type RoutePlan struct {
	FloorGroupID model.UUID
	TargetGroups []model.UUID
	Recipients   []RecipientRoute
}

// Snapshot is a serializable view of the current topology state.
type Snapshot struct {
	Endpoints []model.Endpoint    `json:"endpoints"`
	Groups    []model.Group       `json:"groups"`
	Patches   []model.Group       `json:"patches"`
	Peers     []model.PeerBinding `json:"peers"`
}

type peerEntry struct {
	addr      *net.UDPAddr
	updatedAt time.Time
}

// Store maintains the in-memory Radio topology and enforces group_rules.md invariants.
type Store struct {
	mu                 sync.RWMutex
	endpoints          map[model.UUID]model.Endpoint
	groups             map[model.UUID]model.Group
	numberToID         map[string]model.UUID
	staticGroupToPatch map[model.UUID]model.UUID
	peers              map[model.UUID]peerEntry
}

// NewStore creates an empty topology Store.
func NewStore() *Store {
	return &Store{
		endpoints:          make(map[model.UUID]model.Endpoint),
		groups:             make(map[model.UUID]model.Group),
		numberToID:         make(map[string]model.UUID),
		staticGroupToPatch: make(map[model.UUID]model.UUID),
		peers:              make(map[model.UUID]peerEntry),
	}
}

// LookupByNumber resolves a call number in the shared namespace to its Node.
func (s *Store) LookupByNumber(number string) (model.Node, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	id, ok := s.numberToID[number]
	if !ok {
		return model.Node{}, false
	}
	if ep, ok := s.endpoints[id]; ok {
		return ep.Node, true
	}
	if g, ok := s.groups[id]; ok {
		return g.Node, true
	}
	return model.Node{}, false
}

// CreateEndpoint validates and registers a new Endpoint.
func (s *Store) CreateEndpoint(ep model.Endpoint) (model.Endpoint, error) {
	if ep.ID.IsZero() {
		ep.ID = model.NewUUID()
	}
	ep.Type = model.NodeTypeEndpoint
	if ep.EndpointType == "" {
		ep.EndpointType = model.EndpointTypeDigital
	}
	if !ep.EndpointType.Valid() {
		return model.Endpoint{}, fmt.Errorf("%w: unknown endpointType %q", ErrInvalidNode, ep.EndpointType)
	}
	if err := model.ValidateNodeInfo(ep.Info); err != nil {
		return model.Endpoint{}, fmt.Errorf("%w: %v", ErrInvalidNode, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.idExistsLocked(ep.ID) {
		return model.Endpoint{}, fmt.Errorf("%w: %s", ErrAlreadyExists, ep.ID)
	}
	if existingID, taken := s.numberToID[ep.Info.Number]; taken {
		return model.Endpoint{}, fmt.Errorf("%w: %q is owned by %s", ErrNumberInUse, ep.Info.Number, existingID)
	}

	s.endpoints[ep.ID] = ep
	s.numberToID[ep.Info.Number] = ep.ID
	return ep, nil
}

// GetEndpoint returns an Endpoint by UUID.
func (s *Store) GetEndpoint(id model.UUID) (model.Endpoint, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ep, ok := s.endpoints[id]
	return ep, ok
}

// ListEndpoints returns all Endpoints sorted by call number.
func (s *Store) ListEndpoints() []model.Endpoint {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Endpoint, 0, len(s.endpoints))
	for _, ep := range s.endpoints {
		out = append(out, ep)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Info.Number < out[j].Info.Number })
	return out
}

// UpdateEndpointInfo updates an Endpoint's mutable number and name while preserving its ID and memberships.
func (s *Store) UpdateEndpointInfo(id model.UUID, info model.NodeInfo) (model.Endpoint, error) {
	if err := model.ValidateNodeInfo(info); err != nil {
		return model.Endpoint{}, fmt.Errorf("%w: %v", ErrInvalidNode, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	ep, ok := s.endpoints[id]
	if !ok {
		return model.Endpoint{}, fmt.Errorf("%w: endpoint %s", ErrNotFound, id)
	}
	if ep.Info.Number != info.Number {
		if existingID, taken := s.numberToID[info.Number]; taken && existingID != id {
			return model.Endpoint{}, fmt.Errorf("%w: %q is owned by %s", ErrNumberInUse, info.Number, existingID)
		}
		delete(s.numberToID, ep.Info.Number)
		s.numberToID[info.Number] = id
	}
	ep.Info = info
	s.endpoints[id] = ep
	return ep, nil
}

// DeleteEndpoint removes an Endpoint, its peer binding, and its references from groups.
func (s *Store) DeleteEndpoint(id model.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	ep, ok := s.endpoints[id]
	if !ok {
		return fmt.Errorf("%w: endpoint %s", ErrNotFound, id)
	}
	delete(s.endpoints, id)
	delete(s.numberToID, ep.Info.Number)
	delete(s.peers, id)

	for gid, g := range s.groups {
		if g.IsPatch() {
			continue
		}
		filtered := make([]model.NodeRef, 0, len(g.Members))
		changed := false
		for _, m := range g.Members {
			if m.ID == id {
				changed = true
				continue
			}
			filtered = append(filtered, m)
		}
		if changed {
			g.Members = filtered
			s.groups[gid] = g
		}
	}
	return nil
}

// CreateGroup validates and registers a STATIC group, DYNAMIC/ENDPOINT group, or DYNAMIC/GROUP patch.
func (s *Store) CreateGroup(g model.Group) (model.Group, error) {
	if g.ID.IsZero() {
		g.ID = model.NewUUID()
	}
	g.Type = model.NodeTypeGroup
	if !g.GroupType.Valid() {
		return model.Group{}, fmt.Errorf("%w: unknown groupType %q", ErrInvalidNode, g.GroupType)
	}
	if err := model.ValidateNodeInfo(g.Info); err != nil {
		return model.Group{}, fmt.Errorf("%w: %v", ErrInvalidNode, err)
	}

	switch g.GroupType {
	case model.GroupTypeStatic:
		if g.MemberType != "" {
			return model.Group{}, fmt.Errorf("%w: STATIC group must not set memberType", ErrInvalidNode)
		}
		if g.ExpiresAt != nil {
			return model.Group{}, fmt.Errorf("%w: STATIC group cannot have expiresAt", ErrInvalidNode)
		}
	case model.GroupTypeDynamic:
		if !g.MemberType.Valid() {
			return model.Group{}, fmt.Errorf("%w: DYNAMIC group requires memberType ENDPOINT or GROUP", ErrInvalidNode)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.idExistsLocked(g.ID) {
		return model.Group{}, fmt.Errorf("%w: %s", ErrAlreadyExists, g.ID)
	}
	if existingID, taken := s.numberToID[g.Info.Number]; taken {
		return model.Group{}, fmt.Errorf("%w: %q is owned by %s", ErrNumberInUse, g.Info.Number, existingID)
	}

	if err := s.validateGroupMembersLocked(g.ID, g.GroupType, g.MemberType, g.Members); err != nil {
		return model.Group{}, err
	}

	stored := g.Clone()
	if stored.Members == nil {
		stored.Members = []model.NodeRef{}
	}
	s.groups[stored.ID] = stored
	s.numberToID[stored.Info.Number] = stored.ID
	if stored.IsPatch() {
		for _, m := range stored.Members {
			s.staticGroupToPatch[m.ID] = stored.ID
		}
	}
	return stored.Clone(), nil
}

// GetGroup returns a Group by UUID.
func (s *Store) GetGroup(id model.UUID) (model.Group, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.groups[id]
	if !ok {
		return model.Group{}, false
	}
	return g.Clone(), true
}

// ListGroups returns groups filtered by whether they are patches. If patchesOnly is nil, returns all groups.
func (s *Store) ListGroups(patchesOnly *bool) []model.Group {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.Group, 0, len(s.groups))
	for _, g := range s.groups {
		if patchesOnly != nil && g.IsPatch() != *patchesOnly {
			continue
		}
		out = append(out, g.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Info.Number < out[j].Info.Number })
	return out
}

// UpdateGroupInfo updates a Group's mutable number and name without altering immutable classification fields.
func (s *Store) UpdateGroupInfo(id model.UUID, info model.NodeInfo) (model.Group, error) {
	if err := model.ValidateNodeInfo(info); err != nil {
		return model.Group{}, fmt.Errorf("%w: %v", ErrInvalidNode, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	g, ok := s.groups[id]
	if !ok {
		return model.Group{}, fmt.Errorf("%w: group %s", ErrNotFound, id)
	}
	if g.Info.Number != info.Number {
		if existingID, taken := s.numberToID[info.Number]; taken && existingID != id {
			return model.Group{}, fmt.Errorf("%w: %q is owned by %s", ErrNumberInUse, info.Number, existingID)
		}
		delete(s.numberToID, g.Info.Number)
		s.numberToID[info.Number] = id
	}
	g.Info = info
	s.groups[id] = g
	return g.Clone(), nil
}

// SetGroupMembers replaces a Group's member list while re-validating all group_rules.md constraints.
func (s *Store) SetGroupMembers(id model.UUID, members []model.NodeRef) (model.Group, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	g, ok := s.groups[id]
	if !ok {
		return model.Group{}, fmt.Errorf("%w: group %s", ErrNotFound, id)
	}
	if err := s.validateGroupMembersLocked(g.ID, g.GroupType, g.MemberType, members); err != nil {
		return model.Group{}, err
	}

	if g.IsPatch() {
		for _, oldMember := range g.Members {
			delete(s.staticGroupToPatch, oldMember.ID)
		}
		for _, newMember := range members {
			s.staticGroupToPatch[newMember.ID] = g.ID
		}
	}

	cp := make([]model.NodeRef, len(members))
	copy(cp, members)
	g.Members = cp
	s.groups[id] = g
	return g.Clone(), nil
}

// DeleteGroup removes a group or dissolves a dynamic group/patch.
// Endpoints are never permitted to dissolve dynamic groups or patches (group_rules.md).
func (s *Store) DeleteGroup(id model.UUID, actor model.Actor) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	g, ok := s.groups[id]
	if !ok {
		return fmt.Errorf("%w: group %s", ErrNotFound, id)
	}
	if g.GroupType == model.GroupTypeDynamic && actor == model.ActorEndpoint {
		return fmt.Errorf("%w: endpoints cannot dissolve dynamic groups or patches", ErrPermissionDenied)
	}
	if g.GroupType == model.GroupTypeStatic {
		if patchID, patched := s.staticGroupToPatch[id]; patched {
			return fmt.Errorf("%w: group %s is in patch %s", ErrGroupInActivePatch, id, patchID)
		}
	}

	s.deleteGroupLocked(g)
	return nil
}

// ExpireDynamicGroups dissolves any dynamic groups or patches whose ExpiresAt <= now.
func (s *Store) ExpireDynamicGroups(now time.Time) []model.UUID {
	s.mu.Lock()
	defer s.mu.Unlock()

	var expired []model.UUID
	for _, g := range s.groups {
		if g.GroupType == model.GroupTypeDynamic && g.ExpiresAt != nil && !g.ExpiresAt.After(now) {
			s.deleteGroupLocked(g)
			expired = append(expired, g.ID)
		}
	}
	return expired
}

// BindPeer associates an existing Endpoint UUID with its current UDP socket address.
func (s *Store) BindPeer(nodeID model.UUID, addr *net.UDPAddr) error {
	if addr == nil {
		return fmt.Errorf("%w: nil UDP address", ErrInvalidNode)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.endpoints[nodeID]; !ok {
		return fmt.Errorf("%w: endpoint %s", ErrNotFound, nodeID)
	}
	cp := &net.UDPAddr{
		IP:   append(net.IP(nil), addr.IP...),
		Port: addr.Port,
		Zone: addr.Zone,
	}
	s.peers[nodeID] = peerEntry{
		addr:      cp,
		updatedAt: time.Now().UTC(),
	}
	return nil
}

// UnbindPeer removes the registered UDP socket address for an endpoint.
func (s *Store) UnbindPeer(nodeID model.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.endpoints[nodeID]; !ok {
		return fmt.Errorf("%w: endpoint %s", ErrNotFound, nodeID)
	}
	delete(s.peers, nodeID)
	return nil
}

// GetPeer returns a copy of the bound UDP address for an endpoint.
func (s *Store) GetPeer(nodeID model.UUID) (*net.UDPAddr, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	p, ok := s.peers[nodeID]
	if !ok || p.addr == nil {
		return nil, false
	}
	return &net.UDPAddr{
		IP:   append(net.IP(nil), p.addr.IP...),
		Port: p.addr.Port,
		Zone: p.addr.Zone,
	}, true
}

// ListPeers returns all currently bound endpoint UDP addresses.
func (s *Store) ListPeers() []model.PeerBinding {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]model.PeerBinding, 0, len(s.peers))
	for id, p := range s.peers {
		out = append(out, model.PeerBinding{
			NodeID:    id,
			UDPAddr:   p.addr.String(),
			UpdatedAt: p.updatedAt,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID.String() < out[j].NodeID.String() })
	return out
}

// Snapshot returns a full consistent view of the topology.
func (s *Store) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	endpoints := make([]model.Endpoint, 0, len(s.endpoints))
	for _, ep := range s.endpoints {
		endpoints = append(endpoints, ep)
	}
	sort.Slice(endpoints, func(i, j int) bool { return endpoints[i].Info.Number < endpoints[j].Info.Number })

	groups := make([]model.Group, 0)
	patches := make([]model.Group, 0)
	for _, g := range s.groups {
		if g.IsPatch() {
			patches = append(patches, g.Clone())
		} else {
			groups = append(groups, g.Clone())
		}
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].Info.Number < groups[j].Info.Number })
	sort.Slice(patches, func(i, j int) bool { return patches[i].Info.Number < patches[j].Info.Number })

	peers := make([]model.PeerBinding, 0, len(s.peers))
	for id, p := range s.peers {
		peers = append(peers, model.PeerBinding{
			NodeID:    id,
			UDPAddr:   p.addr.String(),
			UpdatedAt: p.updatedAt,
		})
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].NodeID.String() < peers[j].NodeID.String() })

	return Snapshot{
		Endpoints: endpoints,
		Groups:    groups,
		Patches:   patches,
		Peers:     peers,
	}
}

// ResolveFloor returns the top-level floor group UUID for any target group UUID.
func (s *Store) ResolveFloor(targetGroupID model.UUID) (model.UUID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	g, ok := s.groups[targetGroupID]
	if !ok {
		return model.ZeroUUID, fmt.Errorf("%w: group %s", ErrNotFound, targetGroupID)
	}
	if g.GroupType == model.GroupTypeStatic {
		if patchID, patched := s.staticGroupToPatch[g.ID]; patched {
			return patchID, nil
		}
	}
	return g.ID, nil
}

// ResolveRoute validates speaker eligibility, resolves the top-level floor group,
// and computes the per-receiver target groups and UDP addresses.
func (s *Store) ResolveRoute(targetGroupID, speakerNodeID model.UUID, requireMembership bool) (RoutePlan, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if _, ok := s.endpoints[speakerNodeID]; !ok {
		return RoutePlan{}, fmt.Errorf("%w: speaker endpoint %s", ErrNotFound, speakerNodeID)
	}
	targetGroup, ok := s.groups[targetGroupID]
	if !ok {
		return RoutePlan{}, fmt.Errorf("%w: target group %s", ErrNotFound, targetGroupID)
	}

	if requireMembership && !s.isEndpointInGroupLocked(targetGroup, speakerNodeID) {
		return RoutePlan{}, fmt.Errorf("%w: endpoint %s not in group %s", ErrNotMember, speakerNodeID, targetGroupID)
	}

	floorGroupID := targetGroup.ID
	if targetGroup.GroupType == model.GroupTypeStatic {
		if patchID, patched := s.staticGroupToPatch[targetGroup.ID]; patched {
			floorGroupID = patchID
		}
	}

	return s.buildRoutePlanLocked(floorGroupID, speakerNodeID)
}

// ResolveActiveRecipients recomputes current recipients for an active floor group,
// allowing late-entry receivers or updated peer bindings to immediately receive packets.
func (s *Store) ResolveActiveRecipients(floorGroupID, speakerNodeID model.UUID) (RoutePlan, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.buildRoutePlanLocked(floorGroupID, speakerNodeID)
}

func (s *Store) buildRoutePlanLocked(floorGroupID, speakerNodeID model.UUID) (RoutePlan, error) {
	floorGroup, ok := s.groups[floorGroupID]
	if !ok {
		return RoutePlan{}, fmt.Errorf("%w: floor group %s", ErrNotFound, floorGroupID)
	}

	var targetGroups []model.UUID
	if floorGroup.IsPatch() {
		targetGroups = make([]model.UUID, 0, len(floorGroup.Members))
		for _, m := range floorGroup.Members {
			targetGroups = append(targetGroups, m.ID)
		}
	} else {
		targetGroups = []model.UUID{floorGroup.ID}
	}

	recipientOrder := make([]model.UUID, 0)
	recipientGroups := make(map[model.UUID][]model.UUID)

	for _, tgID := range targetGroups {
		tg, ok := s.groups[tgID]
		if !ok {
			continue
		}
		for _, member := range tg.Members {
			if member.ID == speakerNodeID {
				continue
			}
			if _, exists := recipientGroups[member.ID]; !exists {
				recipientOrder = append(recipientOrder, member.ID)
			}
			recipientGroups[member.ID] = append(recipientGroups[member.ID], tgID)
		}
	}

	recipients := make([]RecipientRoute, 0, len(recipientOrder))
	for _, rid := range recipientOrder {
		var addr *net.UDPAddr
		if p, ok := s.peers[rid]; ok && p.addr != nil {
			addr = &net.UDPAddr{
				IP:   append(net.IP(nil), p.addr.IP...),
				Port: p.addr.Port,
				Zone: p.addr.Zone,
			}
		}
		recipients = append(recipients, RecipientRoute{
			NodeID:       rid,
			UDPAddr:      addr,
			TargetGroups: recipientGroups[rid],
		})
	}

	return RoutePlan{
		FloorGroupID: floorGroupID,
		TargetGroups: targetGroups,
		Recipients:   recipients,
	}, nil
}

func (s *Store) isEndpointInGroupLocked(g model.Group, endpointID model.UUID) bool {
	if g.IsPatch() {
		for _, ref := range g.Members {
			sg, ok := s.groups[ref.ID]
			if !ok {
				continue
			}
			for _, epRef := range sg.Members {
				if epRef.ID == endpointID {
					return true
				}
			}
		}
		return false
	}
	for _, ref := range g.Members {
		if ref.ID == endpointID {
			return true
		}
	}
	return false
}

func (s *Store) validateGroupMembersLocked(groupID model.UUID, groupType model.GroupType, memberType model.NodeType, members []model.NodeRef) error {
	seen := make(map[model.UUID]struct{}, len(members))

	isPatch := groupType == model.GroupTypeDynamic && memberType == model.NodeTypeGroup
	if isPatch {
		if len(members) < 2 {
			return fmt.Errorf("%w: patch requires at least 2 distinct static groups", ErrInvalidPatch)
		}
		for _, ref := range members {
			if _, dup := seen[ref.ID]; dup {
				return fmt.Errorf("%w: duplicate member %s", ErrInvalidPatch, ref.ID)
			}
			seen[ref.ID] = struct{}{}

			target, ok := s.groups[ref.ID]
			if !ok || target.GroupType != model.GroupTypeStatic {
				return fmt.Errorf("%w: patch member %s must be an existing STATIC group", ErrInvalidPatch, ref.ID)
			}
			if existingPatchID, patched := s.staticGroupToPatch[ref.ID]; patched && existingPatchID != groupID {
				return fmt.Errorf("%w: static group %s already in patch %s", ErrGroupAlreadyPatched, ref.ID, existingPatchID)
			}
		}
		return nil
	}

	// STATIC group or DYNAMIC/ENDPOINT group: members must be distinct existing endpoints.
	for _, ref := range members {
		if _, dup := seen[ref.ID]; dup {
			return fmt.Errorf("%w: duplicate endpoint %s", ErrInvalidMember, ref.ID)
		}
		seen[ref.ID] = struct{}{}

		if _, ok := s.endpoints[ref.ID]; !ok {
			return fmt.Errorf("%w: member %s must be an existing ENDPOINT", ErrInvalidMember, ref.ID)
		}
	}
	return nil
}

func (s *Store) deleteGroupLocked(g model.Group) {
	delete(s.groups, g.ID)
	delete(s.numberToID, g.Info.Number)
	if g.IsPatch() {
		for _, m := range g.Members {
			if s.staticGroupToPatch[m.ID] == g.ID {
				delete(s.staticGroupToPatch, m.ID)
			}
		}
	}
}

func (s *Store) idExistsLocked(id model.UUID) bool {
	if _, ok := s.endpoints[id]; ok {
		return true
	}
	if _, ok := s.groups[id]; ok {
		return true
	}
	return false
}
