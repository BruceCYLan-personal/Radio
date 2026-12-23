package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/topology"
	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/trunk"
)

func doJSON(t *testing.T, h http.Handler, method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("marshal body: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestHTTPControlAPIFlow(t *testing.T) {
	store := topology.NewStore()
	trunkSrv := trunk.NewServer(store, trunk.Options{})
	h := NewHandler(store, trunkSrv)

	// 1. Create endpoints N1, N2.
	rec := doJSON(t, h, http.MethodPost, "/api/v1/endpoints", map[string]any{
		"number":       "001",
		"name":         "N1",
		"endpointType": "DIGITAL",
	}, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create N1: status=%d body=%s", rec.Code, rec.Body.String())
	}
	var n1 model.Endpoint
	_ = json.Unmarshal(rec.Body.Bytes(), &n1)

	rec = doJSON(t, h, http.MethodPost, "/api/v1/endpoints", map[string]any{
		"number":       "002",
		"name":         "N2",
		"endpointType": "DIGITAL",
	}, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create N2: status=%d body=%s", rec.Code, rec.Body.String())
	}
	var n2 model.Endpoint
	_ = json.Unmarshal(rec.Body.Bytes(), &n2)

	// 2. Lookup by number preserves leading zeros.
	rec = doJSON(t, h, http.MethodGet, "/api/v1/nodes/lookup?number=001", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("lookup 001: status=%d", rec.Code)
	}
	var lookedUp model.Node
	_ = json.Unmarshal(rec.Body.Bytes(), &lookedUp)
	if lookedUp.ID != n1.ID {
		t.Fatalf("lookup mismatch: got %s want %s", lookedUp.ID, n1.ID)
	}

	// 3. Create static groups A and B.
	rec = doJSON(t, h, http.MethodPost, "/api/v1/groups", map[string]any{
		"number":    "100",
		"name":      "Group A",
		"groupType": "STATIC",
		"members":   []model.UUID{n1.ID, n2.ID},
	}, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create A: status=%d body=%s", rec.Code, rec.Body.String())
	}
	var gA model.Group
	_ = json.Unmarshal(rec.Body.Bytes(), &gA)

	rec = doJSON(t, h, http.MethodPost, "/api/v1/groups", map[string]any{
		"number":    "200",
		"name":      "Group B",
		"groupType": "STATIC",
		"members":   []model.UUID{n2.ID},
	}, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create B: status=%d body=%s", rec.Code, rec.Body.String())
	}
	var gB model.Group
	_ = json.Unmarshal(rec.Body.Bytes(), &gB)

	// 4. Create patch A+B.
	rec = doJSON(t, h, http.MethodPost, "/api/v1/patches", map[string]any{
		"number":  "900",
		"name":    "Patch AB",
		"members": []model.UUID{gA.ID, gB.ID},
	}, nil)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create patch: status=%d body=%s", rec.Code, rec.Body.String())
	}
	var patch model.Group
	_ = json.Unmarshal(rec.Body.Bytes(), &patch)

	// 5. Endpoint actor cannot dissolve patch (403 Forbidden).
	rec = doJSON(t, h, http.MethodDelete, "/api/v1/patches/"+patch.ID.String(), nil, map[string]string{
		"X-Radio-Actor": "ENDPOINT",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for endpoint dissolving patch, got %d", rec.Code)
	}

	// 6. Bind passive listener peer UDP address without login.
	rec = doJSON(t, h, http.MethodPut, "/api/v1/peers/"+n2.ID.String(), map[string]any{
		"udpAddr": "127.0.0.1:6002",
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("bind peer: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 7. Health & topology snapshot endpoints work.
	rec = doJSON(t, h, http.MethodGet, "/health", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("health: status=%d", rec.Code)
	}
	rec = doJSON(t, h, http.MethodGet, "/api/v1/topology", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("topology: status=%d", rec.Code)
	}

	// 8. Manager dissolves patch (204 No Content).
	rec = doJSON(t, h, http.MethodDelete, "/api/v1/patches/"+patch.ID.String(), nil, nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("manager delete patch: status=%d body=%s", rec.Code, rec.Body.String())
	}
}
