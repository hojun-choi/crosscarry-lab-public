package privatebudget

import (
	"context"
	"errors"
	"sort"
	"sync"
)

// ScopedClaim selects the budget that owns one endpoint claim.
type ScopedClaim struct {
	Scope string
	BundleClaim
}

// ReserveAcrossOwners groups a command's claims by budget and acquires them
// in stable scope order. Each scope must name a distinct, live owner.
// Callers must keep the owner map stable, use a unique command ID and defer
// the returned release function. A deadline bounds the wait for capacity.
//
// Each ReserveBundle is atomic within its owner. Other commands can see a
// partial set of holds while the remaining owners are being acquired.
func ReserveAcrossOwners(ctx context.Context, owners map[string]*Owner, commandID string, claims []ScopedClaim) (func(), error) {
	if commandID == "" || len(claims) == 0 {
		return nil, errors.New("budget reservation requires a command and claims")
	}
	groups := make(map[string][]BundleClaim)
	scopes := make([]string, 0, len(claims))
	seen := make(map[*Owner]bool)
	for _, claim := range claims {
		owner := owners[claim.Scope]
		if claim.Scope == "" || owner == nil || claim.Cost <= 0 {
			return nil, errors.New("budget claim requires a valid scope and positive cost")
		}
		if _, ok := groups[claim.Scope]; !ok {
			if seen[owner] {
				return nil, errors.New("budget scopes must have distinct owners")
			}
			seen[owner] = true
			scopes = append(scopes, claim.Scope)
		}
		groups[claim.Scope] = append(groups[claim.Scope], claim.BundleClaim)
	}
	sort.Strings(scopes)
	releases := make([]func(), 0, len(scopes))
	for _, scope := range scopes {
		release, err := owners[scope].ReserveBundle(ctx, commandID, groups[scope])
		if err != nil {
			releaseReverse(releases)
			return nil, err
		}
		releases = append(releases, release)
	}
	return sync.OnceFunc(func() { releaseReverse(releases) }), nil
}

func releaseReverse(releases []func()) {
	for i := len(releases) - 1; i >= 0; i-- {
		releases[i]()
	}
}
