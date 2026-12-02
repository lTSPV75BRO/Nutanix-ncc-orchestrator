package main

import (
	"context"
	"os"
	"strings"
	"sync"
	"time"
)

// The dependency watch probes the identity providers this server signs people
// in with (AD/LDAP, OpenID Connect, SAML) in the background, tells the
// notification channels when one stops answering and again when it is back,
// and repairs what is safe to repair on its own:
//
//   - OpenID Connect: after an outage the cached provider is rebuilt, so the
//     discovery document and signing keys are fetched fresh.
//   - SAML: the IdP metadata is fetched again after an outage and once a day,
//     so a rotated IdP signing certificate is picked up without an admin.
//   - AD/LDAP: logins start at the directory server that answered last (see
//     ldapProvider.dialOrder), so one server being down costs one timeout.
//
// A problem is reported after depFailAfter failed probes in a row, so a single
// slow answer does not page anyone. Probes of providers that are not set up
// report ok and never alert.

const (
	defaultDependencyCheckInterval = 5 * time.Minute
	depFailAfter                   = 2
	samlMetadataRefreshEvery       = 24 * time.Hour
)

// depState is what the watch remembers about one probe.
type depState struct {
	status    diagStatus
	message   string
	fails     int       // failed probes in a row
	alerted   bool      // a problem was reported and not yet the recovery
	since     time.Time // when the current problem started
	checkedAt time.Time
}

type depWatchState struct {
	mu              sync.Mutex
	state           map[string]*depState
	lastSAMLRefresh time.Time
}

// depNames name each probe in alerts.
var depNames = map[string]string{
	"ldap-bind":         "Active Directory / LDAP",
	"oidc-discovery":    "OpenID Connect provider",
	"saml-idp-metadata": "SAML identity provider",
	"saml-sp-cert":      "SAML certificate",
	"clock-skew":        "Server clock",
}

// depProblemTitle is the alert title for a probe that is failing.
func depProblemTitle(r diagResult) string {
	switch r.ID {
	case "ldap-bind":
		return "NCC: Active Directory / LDAP sign-in is failing"
	case "oidc-discovery":
		return "NCC: the OpenID Connect provider is not reachable"
	case "saml-idp-metadata":
		return "NCC: the SAML identity provider is not reachable"
	case "saml-sp-cert":
		if r.Status == diagFail {
			return "NCC: the SAML certificate has expired"
		}
		return "NCC: the SAML certificate expires soon"
	case "clock-skew":
		return "NCC: the server clock is out of sync with the SAML identity provider"
	}
	return "NCC: " + r.Title + " is failing"
}

// depProblem reports whether a result needs attention. A clock probe that
// could not reach the IdP is not a clock problem (the metadata probe reports
// the outage), so only a measured skew counts.
func depProblem(r diagResult) bool {
	if r.Status == diagOK {
		return false
	}
	if r.ID == "clock-skew" && r.Hint == "" {
		return false
	}
	return true
}

// startDependencyWatch runs the watch every interval (0 turns it off).
func (s *apiServer) startDependencyWatch(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		serverLog.Info("identity provider watch disabled")
		return
	}
	serverLog.Info("identity provider watch enabled", "every", interval.String())
	go func() {
		first := time.NewTimer(time.Minute)
		defer first.Stop()
		select {
		case <-ctx.Done():
			return
		case <-first.C:
		}
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			guard("identity provider watch", func() { s.checkDependencies(ctx, time.Now()) })
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
}

// checkDependencies runs one round: probe, alert on changes, repair.
func (s *apiServer) checkDependencies(ctx context.Context, now time.Time) {
	results := s.authDiagnostics()
	type change struct {
		r         diagResult
		recovered bool
		since     time.Time
	}
	var changes []change

	s.depWatch.mu.Lock()
	if s.depWatch.state == nil {
		s.depWatch.state = map[string]*depState{}
	}
	seen := map[string]bool{}
	for _, r := range results {
		seen[r.ID] = true
		st := s.depWatch.state[r.ID]
		if st == nil {
			st = &depState{}
			s.depWatch.state[r.ID] = st
		}
		st.status, st.message, st.checkedAt = r.Status, r.Message, now
		if depProblem(r) {
			if st.fails == 0 {
				st.since = now
			}
			st.fails++
			if st.fails >= depFailAfter && !st.alerted {
				st.alerted = true
				changes = append(changes, change{r: r, since: st.since})
			}
			continue
		}
		if st.alerted {
			changes = append(changes, change{r: r, recovered: true, since: st.since})
		}
		st.fails, st.alerted = 0, false
	}
	// A provider that was turned off is not "down" any more.
	for id := range s.depWatch.state {
		if !seen[id] {
			delete(s.depWatch.state, id)
		}
	}
	refreshSAML := now.Sub(s.depWatch.lastSAMLRefresh) >= samlMetadataRefreshEvery
	s.depWatch.mu.Unlock()

	for _, c := range changes {
		name := depNames[c.r.ID]
		if name == "" {
			name = c.r.Title
		}
		if c.recovered {
			serverLog.Info("identity provider recovered", "check", c.r.ID, "down_for", now.Sub(c.since).Round(time.Second).String())
			s.auditEvent("health.dependency.recovered", true, map[string]interface{}{"check": c.r.ID, "down_since": c.since.UTC().Format(time.RFC3339)})
			s.healDependency(ctx, c.r.ID, now)
			if c.r.ID == "saml-idp-metadata" {
				refreshSAML = false // healDependency just did it
			}
			dependencyAlert(s, "auth_dependency_recovered", "NCC: "+name+" is working again", map[string]interface{}{
				"check":    name,
				"message":  c.r.Message,
				"down_for": now.Sub(c.since).Round(time.Second).String(),
			})
			continue
		}
		serverLog.Warn("identity provider problem", "check", c.r.ID, "status", string(c.r.Status), "message", c.r.Message)
		s.auditEvent("health.dependency.failing", false, map[string]interface{}{"check": c.r.ID, "message": c.r.Message})
		dependencyAlert(s, "auth_dependency_failure", depProblemTitle(c.r), map[string]interface{}{
			"check":   name,
			"status":  string(c.r.Status),
			"message": c.r.Message,
			"hint":    c.r.Hint,
			"since":   c.since.UTC().Format(time.RFC3339),
		})
	}
	if refreshSAML {
		s.refreshSAMLMetadata(ctx, now, "daily")
	}
}

// healDependency repairs what an outage may have left stale.
func (s *apiServer) healDependency(ctx context.Context, id string, now time.Time) {
	switch id {
	case "oidc-discovery":
		s.oidcMu.Lock()
		s.oidc = nil
		s.oidcMu.Unlock()
		if _, err := s.currentOIDC(); err != nil {
			serverLog.Warn("self-heal: OpenID Connect provider rebuild failed", "error", err.Error())
			return
		}
		s.auditEvent("selfheal.oidc.rebuild", true, nil)
	case "saml-idp-metadata":
		s.refreshSAMLMetadata(ctx, now, "recovered")
	}
}

// refreshSAMLMetadata fetches the SAML IdP metadata again (only when it comes
// from a URL), so a rotated IdP certificate is trusted without an admin. A
// failed fetch keeps the provider that works.
func (s *apiServer) refreshSAMLMetadata(ctx context.Context, now time.Time, why string) {
	s.depWatch.mu.Lock()
	s.depWatch.lastSAMLRefresh = now
	s.depWatch.mu.Unlock()
	if s.users == nil || s.samlFromFlags || !s.samlIsEnabled() {
		return
	}
	sc := s.users.getSAML()
	if sc == nil || sc.IDPMetadataURL == "" {
		return
	}
	if err := s.reloadSAMLFromStore(ctx); err != nil {
		serverLog.Warn("self-heal: SAML metadata refresh failed; keeping the current one", "why", why, "error", err.Error())
		return
	}
	s.auditEvent("selfheal.saml.metadata_refresh", true, map[string]interface{}{"why": why})
}

// dependencyAlert sends a problem or recovery alert. Like the other
// operational alerts it follows the "run failure" event setting, and the
// delivery controls (quiet hours, maintenance, dedup) apply. Tests replace it.
var dependencyAlert = func(s *apiServer, event, title string, details map[string]interface{}) {
	st, err := s.loadNotifications()
	if err != nil || !st.Enabled || !st.Events.RunFailure {
		return
	}
	s.emit(&st, event, title, details)
}

// dependencyCheckInterval is --dependency-check-interval.
var dependencyCheckInterval time.Duration

// dependencyCheckIntervalFromEnv lets NCC_DEPENDENCY_CHECK_INTERVAL (a Go
// duration, or 0 to turn the watch off) override the flag, for installs that
// set the API server up through its environment file.
func dependencyCheckIntervalFromEnv(flagValue time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv("NCC_DEPENDENCY_CHECK_INTERVAL"))
	if raw == "" {
		return flagValue
	}
	if raw == "0" {
		return 0
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		serverLog.Warn("ignoring NCC_DEPENDENCY_CHECK_INTERVAL", "value", raw)
		return flagValue
	}
	if d > 0 && d < time.Minute {
		d = time.Minute
	}
	return d
}
