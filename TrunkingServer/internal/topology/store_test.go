package topology

import (
	"errors"
	"testing"
	"time"

	"github.com/BruceCYLan-personal/Radio/trunking-server/internal/model"
)

func setupSampleTopology(t *testing.T) (*Store, model.Endpoint, model.Endpoint, model.Endpoint, model.Group, model.Group, model.Group) {
	t.Helper()
	s := NewStore()

	n1, err := s.CreateEndpoint(model.Endpoint{
		Node:         model.Node{Info: model.NodeInfo{Number: "001", Name: "N1"}},
		EndpointType: model.EndpointTypeDigital,
	})
	if err != nil {
		t.Fatalf("create N1: %v", err)
	}
	n2, err := s.CreateEndpoint(model.Endpoint{
		Node:         model.Node{Info: model.NodeInfo{Number: "002", Name: "N2"}},
		EndpointType: model.EndpointTypeDigital,
	})
	if err != nil {
		t.Fatalf("create N2: %v", err)
	}
	n3, err := s.CreateEndpoint(model.Endpoint{
		Node:         model.Node{Info: model.NodeInfo{Number: "003", Name: "N3"}},
		EndpointType: model.EndpointTypeAnalog,
	})
	if err != nil {
		t.Fatalf("create N3: %v", err)
	}

	gA, err := s.CreateGroup(model.Group{
		Node:      model.Node{Info: model.NodeInfo{Number: "100", Name: "A"}},
		GroupType: model.GroupTypeStatic,
		Members:   []model.NodeRef{{ID: n1.ID}, {ID: n2.ID}},
	})
	if err != nil {
		t.Fatalf("create A: %v", err)
	}
	gB, err := s.CreateGroup(model.Group{
		Node:      model.Node{Info: model.NodeInfo{Number: "200", Name: "B"}},
		GroupType: model.GroupTypeStatic,
		Members:   []model.NodeRef{{ID: n2.ID}, {ID: n3.ID}},
	})
	if err != nil {
		t.Fatalf("create B: %v", err)
	}
	gC, err := s.CreateGroup(model.Group{
		Node:      model.Node{Info: model.NodeInfo{Number: "300", Name: "C"}},
		GroupType: model.GroupTypeStatic,
		Members:   []model.NodeRef{{ID: n3.ID}},
	})
	if err != nil {
		t.Fatalf("create C: %v", err)
	}

	return s, n1, n2, n3, gA, gB, gC
}

// Covers Document/group_rules.md acceptance cases 1 & 2:
// - Cross-type number uniqueness (endpoint cannot take group's number; leading zeros preserved)
// - Renumbering endpoint to unused number resolves to same ID and keeps group memberships intact
func TestNumberNamespaceAndRenumbering(t *testing.T) {
	s, n1, _, _, gA, _, _ := setupSampleTopology(t)

	// Leading zero preservation: "001" != "1".
	if node, ok := s.LookupByNumber("001"); !ok || node.ID != n1.ID {
		t.Fatalf("expected lookup '001' -> %s, got %v (%v)", n1.ID, node.ID, ok)
	}
	if _, ok := s.LookupByNumber("1"); ok {
		t.Fatalf("expected '1' not to collide with '001'")
	}

	// Case 1: Changing endpoint number to a group's number must fail.
	if _, err := s.UpdateEndpointInfo(n1.ID, model.NodeInfo{Number: "100", Name: "N1"}); !errors.Is(err, ErrNumberInUse) {
		t.Fatalf("expected ErrNumberInUse, got %v", err)
	}

	// Case 2: Changing endpoint number to unused number preserves UUID and group refs.
	if _, err := s.UpdateEndpointInfo(n1.ID, model.NodeInfo{Number: "009", Name: "N1-Renamed"}); err != nil {
		t.Fatalf("UpdateEndpointInfo failed: %v", err)
	}
	if _, ok := s.LookupByNumber("001"); ok {
		t.Fatalf("old number '001' should no longer resolve")
	}
	node, ok := s.LookupByNumber("009")
	if !ok || node.ID != n1.ID {
		t.Fatalf("new number '009' should resolve to original ID %s", n1.ID)
	}
	gotA, _ := s.GetGroup(gA.ID)
	found := false
	for _, m := range gotA.Members {
		if m.ID == n1.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("group A must still reference endpoint %s after renumbering", n1.ID)
	}
}

// Covers Document/group_rules.md acceptance case 3:
// N1 in static group A can simultaneously join dynamic endpoint groups D1 and D2.
func TestDynamicEndpointGroupCoexistence(t *testing.T) {
	s, n1, n2, _, gA, _, _ := setupSampleTopology(t)

	d1, err := s.CreateGroup(model.Group{
		Node:       model.Node{Info: model.NodeInfo{Number: "501", Name: "D1"}},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeEndpoint,
		Members:    []model.NodeRef{{ID: n1.ID}, {ID: n2.ID}},
	})
	if err != nil {
		t.Fatalf("create D1: %v", err)
	}
	d2, err := s.CreateGroup(model.Group{
		Node:       model.Node{Info: model.NodeInfo{Number: "502", Name: "D2"}},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeEndpoint,
		Members:    []model.NodeRef{{ID: n1.ID}},
	})
	if err != nil {
		t.Fatalf("create D2: %v", err)
	}

	for _, gid := range []model.UUID{gA.ID, d1.ID, d2.ID} {
		if _, err := s.ResolveRoute(gid, n1.ID, true); err != nil {
			t.Fatalf("N1 should remain a valid member of group %s: %v", gid, err)
		}
	}
}

// Covers Document/group_rules.md acceptance cases 4, 5, 6, 7, 8:
// - Patch requires >=2 distinct static groups
// - Static group can participate in at most 1 active patch
// - Cannot patch dynamic endpoint group with static group
// - Endpoint cannot dissolve temporary group or patch
// - Dissolving or expiring patch restores independent floors for A and B
func TestPatchRulesAndLifecycle(t *testing.T) {
	s, n1, _, _, gA, gB, gC := setupSampleTopology(t)

	d1, err := s.CreateGroup(model.Group{
		Node:       model.Node{Info: model.NodeInfo{Number: "501", Name: "D1"}},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeEndpoint,
		Members:    []model.NodeRef{{ID: n1.ID}},
	})
	if err != nil {
		t.Fatalf("create D1: %v", err)
	}

	// Case 4a: Patch with only one group fails.
	if _, err := s.CreateGroup(model.Group{
		Node:       model.Node{Info: model.NodeInfo{Number: "901", Name: "Bad1"}},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeGroup,
		Members:    []model.NodeRef{{ID: gA.ID}},
	}); !errors.Is(err, ErrInvalidPatch) {
		t.Fatalf("expected ErrInvalidPatch for single-member patch, got %v", err)
	}

	// Case 4b: Patch with duplicate [A, A] fails.
	if _, err := s.CreateGroup(model.Group{
		Node:       model.Node{Info: model.NodeInfo{Number: "902", Name: "BadDup"}},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeGroup,
		Members:    []model.NodeRef{{ID: gA.ID}, {ID: gA.ID}},
	}); !errors.Is(err, ErrInvalidPatch) {
		t.Fatalf("expected ErrInvalidPatch for duplicate-member patch, got %v", err)
	}

	// Case 6: Patching dynamic group D1 with static group A fails.
	if _, err := s.CreateGroup(model.Group{
		Node:       model.Node{Info: model.NodeInfo{Number: "903", Name: "BadDyn"}},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeGroup,
		Members:    []model.NodeRef{{ID: d1.ID}, {ID: gA.ID}},
	}); !errors.Is(err, ErrInvalidPatch) {
		t.Fatalf("expected ErrInvalidPatch when patching dynamic group, got %v", err)
	}

	// Valid patch P = [A, B].
	exp := time.Now().UTC().Add(time.Minute)
	p, err := s.CreateGroup(model.Group{
		Node:       model.Node{Info: model.NodeInfo{Number: "900", Name: "PatchAB"}},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeGroup,
		Members:    []model.NodeRef{{ID: gA.ID}, {ID: gB.ID}},
		ExpiresAt:  &exp,
	})
	if err != nil {
		t.Fatalf("create valid patch: %v", err)
	}

	// Both A, B, and P resolve floor to P.
	for _, gid := range []model.UUID{gA.ID, gB.ID, p.ID} {
		floor, err := s.ResolveFloor(gid)
		if err != nil || floor != p.ID {
			t.Fatalf("expected floor %s for %s, got %s (err=%v)", p.ID, gid, floor, err)
		}
	}

	// Case 5: Patching B and C while B is already in P fails.
	if _, err := s.CreateGroup(model.Group{
		Node:       model.Node{Info: model.NodeInfo{Number: "904", Name: "PatchBC"}},
		GroupType:  model.GroupTypeDynamic,
		MemberType: model.NodeTypeGroup,
		Members:    []model.NodeRef{{ID: gB.ID}, {ID: gC.ID}},
	}); !errors.Is(err, ErrGroupAlreadyPatched) {
		t.Fatalf("expected ErrGroupAlreadyPatched, got %v", err)
	}

	// Case 7: Endpoint cannot dissolve temporary group D1 or patch P.
	if err := s.DeleteGroup(d1.ID, model.ActorEndpoint); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied for endpoint dissolving D1, got %v", err)
	}
	if err := s.DeleteGroup(p.ID, model.ActorEndpoint); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied for endpoint dissolving patch P, got %v", err)
	}

	// Case 8: Auto-expiration dissolves P and restores independent floors for A and B.
	expired := s.ExpireDynamicGroups(exp.Add(time.Second))
	if len(expired) != 1 || expired[0] != p.ID {
		t.Fatalf("expected patch %s to expire, got %v", p.ID, expired)
	}
	floorA, _ := s.ResolveFloor(gA.ID)
	floorB, _ := s.ResolveFloor(gB.ID)
	if floorA != gA.ID || floorB != gB.ID {
		t.Fatalf("expected independent floors A=%s B=%s after patch expiry, got %s and %s", gA.ID, gB.ID, floorA, floorB)
	}
}
