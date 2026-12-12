package privatebudget

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

func scopedOwners(t testing.TB) map[string]*Owner {
	t.Helper()
	owners := make(map[string]*Owner)
	for _, scope := range []string{"a", "b", "c"} {
		pool := Pool{Capacity: 2, Window: time.Minute}
		o, err := NewOwner(Config{Aggregate: pool, DefaultEndpoint: pool, QueueSize: 16})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(o.Close)
		owners[scope] = o
	}
	return owners
}

func TestReserveAcrossOwnersReturnsPriorHoldsOnFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	owners := scopedOwners(t)
	claims := []ScopedClaim{
		{"c", BundleClaim{"/read", 3}},
		{"b", BundleClaim{"/read", 2}},
		{"a", BundleClaim{"/read", 2}},
	}
	if release, err := ReserveAcrossOwners(ctx, owners, "failed", claims); release != nil || !errors.Is(err, ErrCostTooLarge) {
		t.Fatalf("expected rejection on c, got %v", err)
	}
	// Retry at full capacity. A leaked hold on either earlier owner blocks it.
	claims[0].Cost = 2
	release, err := ReserveAcrossOwners(ctx, owners, "next", claims)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
}

func TestReserveAcrossOwnersGroupsClaimsAndReleasesOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	owners := scopedOwners(t)
	claims := []ScopedClaim{
		{"b", BundleClaim{"/read", 1}},
		{"a", BundleClaim{"/read", 1}},
		{"b", BundleClaim{"/write", 1}},
	}
	release, err := ReserveAcrossOwners(ctx, owners, "batch", claims)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	for _, c := range claims {
		if err := owners[c.Scope].Admit(WithCommand(ctx, "batch"), c.Endpoint, c.Cost); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(release)
	}
	wg.Wait()
	if err := owners["a"].Admit(ctx, "/read", 1); err != nil {
		t.Fatal(err)
	}
}

func TestReserveAcrossOwnersRejectsUnknownOrAliasedScope(t *testing.T) {
	owners := scopedOwners(t)
	owners["alias"] = owners["a"]
	for _, scope := range []string{"alias", "missing"} {
		claims := []ScopedClaim{{"a", BundleClaim{"/read", 1}}, {scope, BundleClaim{"/read", 1}}}
		if release, err := ReserveAcrossOwners(t.Context(), owners, "batch", claims); err == nil || release != nil {
			t.Errorf("accepted scope %s", scope)
		}
	}
}

func TestReleaseReverse(t *testing.T) {
	var order []int
	var releases []func()
	for i := range 3 {
		releases = append(releases, func() { order = append(order, i) })
	}
	releaseReverse(releases)
	if !slices.Equal(order, []int{2, 1, 0}) {
		t.Fatalf("release order %v", order)
	}
}

func BenchmarkReserveAcrossOwners(b *testing.B) {
	owners := scopedOwners(b)
	ctx := b.Context()
	claims := []ScopedClaim{{"b", BundleClaim{"/read", 1}}, {"a", BundleClaim{"/write", 1}}}
	b.ReportAllocs()
	for b.Loop() {
		release, err := ReserveAcrossOwners(ctx, owners, "batch", claims)
		if err != nil {
			b.Fatal(err)
		}
		release()
	}
}
