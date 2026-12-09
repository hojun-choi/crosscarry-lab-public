package cooldown

import (
	"fmt"
	"sync"
)

// typed venue owner-scope registry.
// OWNERSHIP is structurally separated from COOLDOWN: ownership says which
// single component may run a venue scope and MAY be process-lifetime;
// cooldown says when requests are admitted and is ALWAYS finite. Two owners
// of the SAME scope cannot run simultaneously (the second Acquire is
// rejected); owners of DIFFERENT scopes coexist and stop independently; one
// owner's release frees only its own scope.
//
// Production acquirers (wired in internal/app): the Bithumb notice monitor
// (ScopeBithumbNoticeFeed), the shared strategy-public-tick owner
// (ScopeBithumbPublicMarketdata), and the signed kimchi private/execution
// caller set (ScopeBithumbPrivateAccount).

// Bithumb owner scopes. The registry is venue-generic (scopes are plain
// typed strings), but Bithumb is the only venue with multiple concurrent
// owners today, so only its scopes are named here.
const (
	ScopeBithumbNoticeFeed       = "bithumb:notice-feed"
	ScopeBithumbPublicMarketdata = "bithumb:public-marketdata"
	ScopeBithumbPrivateAccount   = "bithumb:private-account"
)

// OwnerScopes is the process-scoped owner registry. No timers, no goroutines.
type OwnerScopes struct {
	mu   sync.Mutex
	held map[string]string // scope → owner identity
}

func NewOwnerScopes() *OwnerScopes {
	return &OwnerScopes{held: make(map[string]string)}
}

// Acquire claims scope for owner. It fails when the scope is already held —
// same-scope exclusivity; a duplicate owner wiring is a startup bug and must
// fail loudly at the call site. The returned release frees ONLY this scope
// and is idempotent. Ownership may be held for process lifetime.
func (s *OwnerScopes) Acquire(scope, owner string) (func(), error) {
	if scope == "" || owner == "" {
		return func() {}, fmt.Errorf("owner scope acquire: scope %q and owner %q must be non-empty", scope, owner)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if holder, taken := s.held[scope]; taken {
		return func() {}, fmt.Errorf("owner scope %q already held by %q (second owner %q rejected — one physical owner per scope)", scope, holder, owner)
	}
	s.held[scope] = owner
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			delete(s.held, scope)
			s.mu.Unlock()
		})
	}, nil
}

// Holder reports the current owner of scope, if any.
func (s *OwnerScopes) Holder(scope string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	owner, ok := s.held[scope]
	return owner, ok
}

var defaultOwnerScopes = NewOwnerScopes()
var defaultOwnerScopesMu sync.RWMutex

func activeOwnerScopes() *OwnerScopes {
	defaultOwnerScopesMu.RLock()
	s := defaultOwnerScopes
	defaultOwnerScopesMu.RUnlock()
	return s
}

// AcquireOwnerScope claims a scope on the process-default registry.
func AcquireOwnerScope(scope, owner string) (func(), error) {
	return activeOwnerScopes().Acquire(scope, owner)
}

// OwnerScopeHolder reports a scope's holder on the process-default registry.
func OwnerScopeHolder(scope string) (string, bool) {
	return activeOwnerScopes().Holder(scope)
}

// SwapOwnerScopesForTest installs an isolated registry and returns a restore
// function. Deterministic test seam only.
func SwapOwnerScopesForTest(s *OwnerScopes) func() {
	if s == nil {
		s = NewOwnerScopes()
	}
	defaultOwnerScopesMu.Lock()
	previous := defaultOwnerScopes
	defaultOwnerScopes = s
	defaultOwnerScopesMu.Unlock()
	return func() {
		defaultOwnerScopesMu.Lock()
		defaultOwnerScopes = previous
		defaultOwnerScopesMu.Unlock()
	}
}
