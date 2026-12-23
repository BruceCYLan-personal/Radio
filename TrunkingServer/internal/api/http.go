package api

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/topology"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/trunk"
)

// Handler exposes the unauthenticated HTTP control API for topology and peer management.
type Handler struct {
	store *topology.Store
	trunk *trunk.Server
	mux   *http.ServeMux
}

// NewHandler creates an http.Handler wired to the topology store and trunking server.
func NewHandler(store *topology.Store, trunkServer *trunk.Server) *Handler {
	h := &Handler{
		store: store,
		trunk: trunkServer,
		mux:   http.NewServeMux(),
	}
	h.registerRoutes()
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) registerRoutes() {
	h.mux.HandleFunc("GET /health", h.handleHealth)
	h.mux.HandleFunc("GET /api/v1/topology", h.handleTopology)
	h.mux.HandleFunc("GET /api/v1/nodes/lookup", h.handleNodeLookup)

	h.mux.HandleFunc("GET /api/v1/endpoints", h.handleListEndpoints)
	h.mux.HandleFunc("POST /api/v1/endpoints", h.handleCreateEndpoint)
	h.mux.HandleFunc("PATCH /api/v1/endpoints/{id}", h.handleUpdateEndpoint)
	h.mux.HandleFunc("DELETE /api/v1/endpoints/{id}", h.handleDeleteEndpoint)

	h.mux.HandleFunc("GET /api/v1/groups", h.handleListGroups)
	h.mux.HandleFunc("POST /api/v1/groups", h.handleCreateGroup)
	h.mux.HandleFunc("PATCH /api/v1/groups/{id}", h.handleUpdateGroup)
	h.mux.HandleFunc("PUT /api/v1/groups/{id}/members", h.handleSetGroupMembers)
	h.mux.HandleFunc("DELETE /api/v1/groups/{id}", h.handleDeleteGroup)

	h.mux.HandleFunc("GET /api/v1/patches", h.handleListPatches)
	h.mux.HandleFunc("POST /api/v1/patches", h.handleCreatePatch)
	h.mux.HandleFunc("DELETE /api/v1/patches/{id}", h.handleDeletePatch)

	h.mux.HandleFunc("GET /api/v1/peers", h.handleListPeers)
	h.mux.HandleFunc("PUT /api/v1/peers/{nodeId}", h.handleBindPeer)
	h.mux.HandleFunc("DELETE /api/v1/peers/{nodeId}", h.handleUnbindPeer)

	h.mux.HandleFunc("GET /api/v1/streams", h.handleListStreams)
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	udpAddr := ""
	activeStreams := 0
	if h.trunk != nil {
		if a := h.trunk.Addr(); a != nil {
			udpAddr = a.String()
		}
		activeStreams = len(h.trunk.ActiveStreams())
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "ok",
		"udpAddr":       udpAddr,
		"activeStreams": activeStreams,
	})
}

func (h *Handler) handleTopology(w http.ResponseWriter, r *http.Request) {
	snap := h.store.Snapshot()
	var streams []trunk.StreamInfo
	if h.trunk != nil {
		streams = h.trunk.ActiveStreams()
	} else {
		streams = []trunk.StreamInfo{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"endpoints":     snap.Endpoints,
		"groups":        snap.Groups,
		"patches":       snap.Patches,
		"peers":         snap.Peers,
		"activeStreams": streams,
	})
}

func (h *Handler) handleNodeLookup(w http.ResponseWriter, r *http.Request) {
	number := r.URL.Query().Get("number")
	if number == "" {
		writeError(w, http.StatusBadRequest, "missing query parameter: number")
		return
	}
	node, ok := h.store.LookupByNumber(number)
	if !ok {
		writeError(w, http.StatusNotFound, "node not found")
		return
	}
	writeJSON(w, http.StatusOK, node)
}

type createEndpointRequest struct {
	ID           model.UUID         `json:"_id"`
	Number       string             `json:"number"`
	Name         string             `json:"name"`
	EndpointType model.EndpointType `json:"endpointType"`
}

func (h *Handler) handleListEndpoints(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.store.ListEndpoints())
}

func (h *Handler) handleCreateEndpoint(w http.ResponseWriter, r *http.Request) {
	var req createEndpointRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ep, err := h.store.CreateEndpoint(model.Endpoint{
		Node: model.Node{
			ID:   req.ID,
			Type: model.NodeTypeEndpoint,
			Info: model.NodeInfo{Number: req.Number, Name: req.Name},
		},
		EndpointType: req.EndpointType,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, ep)
}

func (h *Handler) handleUpdateEndpoint(w http.ResponseWriter, r *http.Request) {
	id, err := model.ParseUUID(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var info model.NodeInfo
	if err := decodeJSON(r, &info); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	ep, err := h.store.UpdateEndpointInfo(id, info)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ep)
}

func (h *Handler) handleDeleteEndpoint(w http.ResponseWriter, r *http.Request) {
	id, err := model.ParseUUID(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.store.DeleteEndpoint(id); err != nil {
		writeDomainError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type createGroupRequest struct {
	ID         model.UUID      `json:"_id"`
	Number     string          `json:"number"`
	Name       string          `json:"name"`
	GroupType  model.GroupType `json:"groupType"`
	MemberType model.NodeType  `json:"memberType,omitempty"`
	Members    []model.UUID    `json:"members"`
	TTLMs      int64           `json:"ttlMs,omitempty"`
}

func (h *Handler) handleListGroups(w http.ResponseWriter, r *http.Request) {
	patchesOnly := false
	writeJSON(w, http.StatusOK, h.store.ListGroups(&patchesOnly))
}

func (h *Handler) handleCreateGroup(w http.ResponseWriter, r *http.Request) {
	var req createGroupRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	refs := make([]model.NodeRef, len(req.Members))
	for i, m := range req.Members {
		refs[i] = model.NodeRef{ID: m}
	}
	var expiresAt *time.Time
	if req.TTLMs > 0 {
		t := time.Now().UTC().Add(time.Duration(req.TTLMs) * time.Millisecond)
		expiresAt = &t
	}
	gt := req.GroupType
	if gt == "" {
		gt = model.GroupTypeStatic
	}
	g, err := h.store.CreateGroup(model.Group{
		Node: model.Node{
			ID:   req.ID,
			Type: model.NodeTypeGroup,
			Info: model.NodeInfo{Number: req.Number, Name: req.Name},
		},
		GroupType:  gt,
		MemberType: req.MemberType,
		Members:    refs,
		ExpiresAt:  expiresAt,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, g)
}

func (h *Handler) handleUpdateGroup(w http.ResponseWriter, r *http.Request) {
	id, err := model.ParseUUID(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var info model.NodeInfo
	if err := decodeJSON(r, &info); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	g, err := h.store.UpdateGroupInfo(id, info)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, g)
}

type setMembersRequest struct {
	Members []model.UUID `json:"members"`
}

func (h *Handler) handleSetGroupMembers(w http.ResponseWriter, r *http.Request) {
	id, err := model.ParseUUID(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var req setMembersRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	refs := make([]model.NodeRef, len(req.Members))
	for i, m := range req.Members {
		refs[i] = model.NodeRef{ID: m}
	}
	g, err := h.store.SetGroupMembers(id, refs)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, g)
}

func (h *Handler) handleDeleteGroup(w http.ResponseWriter, r *http.Request) {
	id, err := model.ParseUUID(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	actor := parseActor(r)
	if actor == model.ActorManager && h.trunk != nil {
		h.trunk.TerminateFloor(id)
	}
	if err := h.store.DeleteGroup(id, actor); err != nil {
		writeDomainError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type createPatchRequest struct {
	ID      model.UUID   `json:"_id"`
	Number  string       `json:"number"`
	Name    string       `json:"name"`
	Members []model.UUID `json:"members"`
	TTLMs   int64        `json:"ttlMs,omitempty"`
}

func (h *Handler) handleListPatches(w http.ResponseWriter, r *http.Request) {
	patchesOnly := true
	writeJSON(w, http.StatusOK, h.store.ListGroups(&patchesOnly))
}

func (h *Handler) handleCreatePatch(w http.ResponseWriter, r *http.Request) {
	var req createPatchRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	refs := make([]model.NodeRef, len(req.Members))
	for i, m := range req.Members {
		refs[i] = model.NodeRef{ID: m}
	}
	var expiresAt *time.Time
	if req.TTLMs > 0 {
		t := time.Now().UTC().Add(time.Duration(req.TTLMs) * time.Millisecond)
		expiresAt = &t
	}
	patch, err := h.store.CreateGroup(model.Group{
		Node: model.Node{
			ID:   req.ID,
			Type: model.NodeTypeGroup,
			Info: model.NodeInfo{Number: req.Number, Name: req.Name},
		},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeGroup,
		Members:    refs,
		ExpiresAt:  expiresAt,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, patch)
}

func (h *Handler) handleDeletePatch(w http.ResponseWriter, r *http.Request) {
	id, err := model.ParseUUID(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	actor := parseActor(r)
	if actor == model.ActorManager && h.trunk != nil {
		h.trunk.TerminateFloor(id)
	}
	if err := h.store.DeleteGroup(id, actor); err != nil {
		writeDomainError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type bindPeerRequest struct {
	UDPAddr string `json:"udpAddr"`
}

func (h *Handler) handleListPeers(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.store.ListPeers())
}

func (h *Handler) handleBindPeer(w http.ResponseWriter, r *http.Request) {
	nodeID, err := model.ParseUUID(r.PathValue("nodeId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	var req bindPeerRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	udpAddr, err := net.ResolveUDPAddr("udp", req.UDPAddr)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid udpAddr: "+err.Error())
		return
	}
	if err := h.store.BindPeer(nodeID, udpAddr); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, model.PeerBinding{
		NodeID:    nodeID,
		UDPAddr:   udpAddr.String(),
		UpdatedAt: time.Now().UTC(),
	})
}

func (h *Handler) handleUnbindPeer(w http.ResponseWriter, r *http.Request) {
	nodeID, err := model.ParseUUID(r.PathValue("nodeId"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.store.UnbindPeer(nodeID); err != nil {
		writeDomainError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleListStreams(w http.ResponseWriter, r *http.Request) {
	if h.trunk == nil {
		writeJSON(w, http.StatusOK, []trunk.StreamInfo{})
		return
	}
	writeJSON(w, http.StatusOK, h.trunk.ActiveStreams())
}

func parseActor(r *http.Request) model.Actor {
	if strings.EqualFold(r.Header.Get("X-Radio-Actor"), string(model.ActorEndpoint)) {
		return model.ActorEndpoint
	}
	return model.ActorManager
}

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

func writeDomainError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, topology.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, topology.ErrPermissionDenied):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, topology.ErrAlreadyExists),
		errors.Is(err, topology.ErrNumberInUse),
		errors.Is(err, topology.ErrGroupAlreadyPatched),
		errors.Is(err, topology.ErrGroupInActivePatch):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusBadRequest, err.Error())
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
