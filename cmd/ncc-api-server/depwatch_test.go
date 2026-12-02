package main

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

type sentAlert struct{ event, title string }

func captureDependencyAlerts(t *testing.T) *[]sentAlert {
	t.Helper()
	var mu sync.Mutex
	got := &[]sentAlert{}
	prev := dependencyAlert
	dependencyAlert = func(_ *apiServer, event, title string, _ map[string]interface{}) {
		mu.Lock()
		defer mu.Unlock()
		*got = append(*got, sentAlert{event, title})
	}
	t.Cleanup(func() { dependencyAlert = prev })
	return got
}

func TestDependencyWatchAlertsOnOutageAndRecovery(t *testing.T) {
	s := newDBServer(t)
	if err := s.users.setOIDC(&oidcPersisted{Enabled: true, IssuerURL: "https://localhost:1", ClientID: "c", RootURL: "https://ncc.example.com"}); err != nil {
		t.Fatal(err)
	}
	down := true
	prev := oidcDiscoveryProbe
	oidcDiscoveryProbe = func(string) error {
		if down {
			return errors.New("dial tcp: connection refused")
		}
		return nil
	}
	t.Cleanup(func() { oidcDiscoveryProbe = prev })
	alerts := captureDependencyAlerts(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

	s.checkDependencies(ctx, now)
	if len(*alerts) != 0 {
		t.Fatalf("one failed probe alerted: %v", *alerts)
	}
	s.checkDependencies(ctx, now.Add(5*time.Minute))
	if len(*alerts) != 1 || (*alerts)[0].event != "auth_dependency_failure" || !strings.Contains((*alerts)[0].title, "OpenID Connect") {
		t.Fatalf("after two failed probes: %v", *alerts)
	}
	s.checkDependencies(ctx, now.Add(10*time.Minute))
	if len(*alerts) != 1 {
		t.Fatalf("the same outage alerted twice: %v", *alerts)
	}

	down = false
	s.checkDependencies(ctx, now.Add(15*time.Minute))
	if len(*alerts) != 2 || (*alerts)[1].event != "auth_dependency_recovered" {
		t.Fatalf("recovery: %v", *alerts)
	}
	s.checkDependencies(ctx, now.Add(20*time.Minute))
	if len(*alerts) != 2 {
		t.Fatalf("recovery alerted twice: %v", *alerts)
	}
}

func TestDependencyWatchQuietWithoutProviders(t *testing.T) {
	s := newDBServer(t)
	alerts := captureDependencyAlerts(t)
	for i := 0; i < 3; i++ {
		s.checkDependencies(context.Background(), time.Now().Add(time.Duration(i)*time.Minute))
	}
	if len(*alerts) != 0 {
		t.Fatalf("alerts without any provider set up: %v", *alerts)
	}
}

func TestDependencyProblemIgnoresAnUnreachableClockProbe(t *testing.T) {
	if depProblem(diagResult{ID: "clock-skew", Status: diagWarn, Message: "could not reach IdP"}) {
		t.Fatal("an unreachable IdP is reported by the metadata probe, not as clock skew")
	}
	if !depProblem(diagResult{ID: "clock-skew", Status: diagWarn, Hint: "Sync the host clock"}) {
		t.Fatal("a measured skew is a problem")
	}
}

func TestDependencyCheckIntervalFromEnv(t *testing.T) {
	t.Setenv("NCC_DEPENDENCY_CHECK_INTERVAL", "0")
	if got := dependencyCheckIntervalFromEnv(5 * time.Minute); got != 0 {
		t.Fatalf("0 = %v", got)
	}
	t.Setenv("NCC_DEPENDENCY_CHECK_INTERVAL", "10s")
	if got := dependencyCheckIntervalFromEnv(5 * time.Minute); got != time.Minute {
		t.Fatalf("10s = %v, want the 1m floor", got)
	}
	t.Setenv("NCC_DEPENDENCY_CHECK_INTERVAL", "nonsense")
	if got := dependencyCheckIntervalFromEnv(5 * time.Minute); got != 5*time.Minute {
		t.Fatalf("bad value = %v", got)
	}
}

func TestLDAPDialOrderStartsAtTheLastGoodServer(t *testing.T) {
	p := &ldapProvider{urls: []string{"ldap://dc1", "ldap://dc2", "ldap://dc3"}}
	if got := p.dialOrder(); got[0] != 0 || len(got) != 3 {
		t.Fatalf("default order = %v", got)
	}
	p.preferred.Store(2)
	if got := p.dialOrder(); got[0] != 2 || got[1] != 0 || got[2] != 1 {
		t.Fatalf("after dc3 answered = %v", got)
	}
	if ldapDialTimeout(0) != 10*time.Second || ldapDialTimeout(3*time.Second) != 3*time.Second {
		t.Fatal("dial timeout bounds")
	}
}

func TestDedupCountsEachProviderOnItsOwn(t *testing.T) {
	s := &apiServer{}
	st := &notificationState{Throttle: notificationThrottle{DedupWindowSec: 3600}}
	now := time.Now()
	if sup, _ := s.notificationSuppressedKey(st, "auth_dependency_failure", "auth_dependency_failure:Active Directory / LDAP", now); sup {
		t.Fatal("first alert suppressed")
	}
	if sup, _ := s.notificationSuppressedKey(st, "auth_dependency_failure", "auth_dependency_failure:OpenID Connect provider", now.Add(time.Minute)); sup {
		t.Fatal("an outage of another provider was deduplicated away")
	}
	if sup, _ := s.notificationSuppressedKey(st, "auth_dependency_failure", "auth_dependency_failure:Active Directory / LDAP", now.Add(2*time.Minute)); !sup {
		t.Fatal("the same provider within the window is a repeat")
	}
}

func TestDefaultSelfHealInterval(t *testing.T) {
	t.Setenv("NCC_SELF_HEAL_INTERVAL", "")
	if got := defaultSelfHealInterval(0, false, false); got != defaultSelfHealEvery {
		t.Fatalf("unset on a host = %v", got)
	}
	if got := defaultSelfHealInterval(0, true, false); got != 0 {
		t.Fatalf("--self-heal-interval 0 = %v, want off", got)
	}
	if got := defaultSelfHealInterval(0, false, true); got != 0 {
		t.Fatalf("unset on Kubernetes = %v, want off", got)
	}
	t.Setenv("NCC_SELF_HEAL_INTERVAL", "1h")
	if got := defaultSelfHealInterval(0, false, true); got != time.Hour {
		t.Fatalf("env = %v", got)
	}
	t.Setenv("NCC_SELF_HEAL_INTERVAL", "0")
	if got := defaultSelfHealInterval(0, false, false); got != 0 {
		t.Fatalf("env 0 = %v", got)
	}
}
