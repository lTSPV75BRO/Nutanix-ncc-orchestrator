package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-ldap/ldap/v3"
)

// defaultLDAPUserFilter matches an Active Directory user by either the plain
// sAMAccountName ("jdoe") or the full userPrincipalName ("jdoe@corp.example.com"),
// so users can sign in with whichever form they know. Every "%s" placeholder is
// replaced with the (filter-escaped) login name.
const defaultLDAPUserFilter = "(&(objectClass=user)(|(sAMAccountName=%s)(userPrincipalName=%s)))"

const (
	defaultLDAPUsernameAttr = "sAMAccountName"
	defaultLDAPGroupAttr    = "memberOf"
	defaultLDAPTimeout      = 10 * time.Second
)

// ldapPersisted is the runtime, admin-editable LDAP/Active Directory
// configuration stored in the user database. BindPassword is a secret and is
// never returned over the API (GET reports has_bind_password instead).
type ldapPersisted struct {
	Enabled            bool   `json:"enabled"`
	URL                string `json:"url"`                 // ldap(s)://host:port, comma-separated for failover
	StartTLS           bool   `json:"start_tls,omitempty"` // upgrade a plain ldap:// connection with StartTLS
	InsecureSkipVerify bool   `json:"insecure_skip_verify,omitempty"`
	CACertPEM          string `json:"ca_cert_pem,omitempty"` // PEM bundle to verify the server cert
	BindDN             string `json:"bind_dn,omitempty"`     // read-only service account
	BindPassword       string `json:"bind_password,omitempty"`
	BaseDN             string `json:"base_dn"`               // search base for users
	UserFilter         string `json:"user_filter,omitempty"` // %s -> escaped login name
	UsernameAttr       string `json:"username_attribute,omitempty"`
	GroupAttr          string `json:"group_attribute,omitempty"`
	RoleMapRaw         string `json:"role_map,omitempty"` // group(CN or DN)=role, comma-separated
	DefaultRole        string `json:"default_role,omitempty"`

	// The fields above are the default directory profile. A config saved
	// before directory profiles existed is exactly a default profile, so it
	// needs no migration. UPNSuffixes/NetBIOSNames optionally claim login
	// names for the default profile (so "CORP\jdoe" is accepted); Profiles
	// adds further directories picked by the login name's domain part. See
	// ldapprofiles.go.
	UPNSuffixes  []string      `json:"upn_suffixes,omitempty"`
	NetBIOSNames []string      `json:"netbios_names,omitempty"`
	Profiles     []ldapProfile `json:"profiles,omitempty"`
}

// configured reports whether the persisted config is complete enough to enable.
func (c *ldapPersisted) configured() bool {
	if c == nil || !c.Enabled {
		return false
	}
	return strings.TrimSpace(c.URL) != "" && strings.TrimSpace(c.BaseDN) != ""
}

// ldapAuthenticator verifies a username/password against the directory and
// resolves the caller's role. It is an interface so login dispatch can be
// unit-tested with a fake (no live server needed).
type ldapAuthenticator interface {
	// authenticate returns (role, canonicalUsername, groups, ok, err). groups is
	// the user's directory group values (memberOf) so the caller can persist
	// them for cluster-group membership. ok is false for a bad password or
	// unknown user (err stays nil for those expected cases); err is non-nil only
	// for operational failures (dial/bind/search errors).
	authenticate(username, password string) (Role, string, []string, bool, error)
	// searchDirectory finds groups and/or users matching query (substring match
	// on common name attributes) so admins can pick AD principals for cluster
	// groups via type-ahead. kind is "group", "user", or "all"; limit caps the
	// result count. Requires the configured service-account bind.
	searchDirectory(query, kind string, limit int) ([]directoryEntry, error)
}

// directoryEntry is a single AD/LDAP match returned by searchDirectory. Value is
// the identifier an admin should store for a cluster group (the full DN for a
// group; the sAMAccountName for a user), while Name/DN are for display.
type directoryEntry struct {
	Type  string `json:"type"`  // "group" | "user"
	Value string `json:"value"` // what to store (group DN; user sAMAccountName)
	Name  string `json:"name"`  // display name (displayName/cn)
	DN    string `json:"dn"`    // full distinguished name
	UPN   string `json:"upn,omitempty"`
	// Directory is the profile the entry came from; empty for the default.
	Directory string `json:"directory,omitempty"`
}

// ldapProvider is the live, resolved LDAP/AD client built from ldapPersisted.
type ldapProvider struct {
	// name is the directory profile ("default" for the top-level config);
	// upnSuffixes (lowercase) and netbiosNames (uppercase) are the login-name
	// domains it claims. Set by buildLDAPRouter.
	name         string
	upnSuffixes  []string
	netbiosNames []string
	urls         []string
	startTLS     bool
	insecure     bool
	caPEM        string
	bindDN       string
	bindPassword string
	baseDN       string
	userFilter   string
	usernameAttr string
	groupAttr    string
	roleMap      map[string]Role // keys lowercased for case-insensitive AD matching
	defaultRole  Role
	timeout      time.Duration

	// preferred is the index in urls of the server that answered last. Logins
	// start there, so a domain controller that is down costs one timeout once,
	// not on every sign-in (self-healing failover).
	preferred atomic.Int32

	// lookupOverride replaces the directory round trip in tests.
	lookupOverride func(username, password string) (ldapLookupResult, bool, error)
}

// buildLDAPProvider resolves a persisted config into a live provider. The bool
// reports whether LDAP is enabled+configured; (nil, false, nil) means disabled.
func buildLDAPProvider(c *ldapPersisted) (*ldapProvider, bool, error) {
	if !c.configured() {
		return nil, false, nil
	}
	urls := []string{}
	for _, u := range strings.Split(c.URL, ",") {
		if u = strings.TrimSpace(u); u != "" {
			urls = append(urls, u)
		}
	}
	if len(urls) == 0 {
		return nil, false, errors.New("ldap: no server url configured")
	}
	// AD group keys are DNs (e.g. CN=NCC-Admins,OU=Groups,DC=corp,DC=com) which
	// contain many "=" characters, so the role is parsed off the LAST "=" rather
	// than the first (unlike the SAML attribute map). Keys are lowercased because
	// AD DNs/CNs are case-insensitive.
	lowered, err := parseLDAPRoleMap(c.RoleMapRaw)
	if err != nil {
		return nil, false, err
	}
	defaultRole := RoleViewer
	if r, ok := parseRole(c.DefaultRole); ok {
		defaultRole = r
	}
	p := &ldapProvider{
		name:         ldapDefaultProfileName,
		upnSuffixes:  normalizeUPNSuffixes(c.UPNSuffixes),
		netbiosNames: normalizeNetBIOSNames(c.NetBIOSNames),
		urls:         urls,
		startTLS:     c.StartTLS,
		insecure:     c.InsecureSkipVerify,
		caPEM:        c.CACertPEM,
		bindDN:       strings.TrimSpace(c.BindDN),
		bindPassword: c.BindPassword,
		baseDN:       strings.TrimSpace(c.BaseDN),
		userFilter:   defaultIfEmpty(c.UserFilter, defaultLDAPUserFilter),
		usernameAttr: defaultIfEmpty(c.UsernameAttr, defaultLDAPUsernameAttr),
		groupAttr:    defaultIfEmpty(c.GroupAttr, defaultLDAPGroupAttr),
		roleMap:      lowered,
		defaultRole:  defaultRole,
		timeout:      defaultLDAPTimeout,
	}
	return p, true, nil
}

// parseLDAPRoleMap parses "group=role" entries where group may be a full AD DN
// (which itself contains commas and "="). Entries are separated by newlines or
// semicolons (a comma cannot be used because DNs contain commas), and the role
// is taken from the final "=". Keys are lowercased for case-insensitive match.
func parseLDAPRoleMap(raw string) (map[string]Role, error) {
	m := map[string]Role{}
	entries := strings.FieldsFunc(raw, func(r rune) bool { return r == '\n' || r == ';' })
	for _, line := range entries {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		idx := strings.LastIndex(line, "=")
		if idx < 0 {
			return nil, fmt.Errorf("invalid ldap role mapping %q (want group=role)", line)
		}
		key := strings.TrimSpace(line[:idx])
		role, ok := parseRole(strings.TrimSpace(line[idx+1:]))
		if key == "" || !ok {
			return nil, fmt.Errorf("invalid ldap role mapping %q (want group=role)", line)
		}
		m[strings.ToLower(key)] = role
	}
	return m, nil
}

// roleFromGroups maps directory group values (full DNs) to the highest matching
// local role, falling back to the configured default. Each group is matched
// both by its full DN and by its extracted CN, case-insensitively, so admins
// can map either "CN=NCC-Admins,OU=...=admin" or just "NCC-Admins=admin".
func (p *ldapProvider) roleFromGroups(groups []string) Role {
	best := RoleNone
	for _, g := range groups {
		g = strings.TrimSpace(g)
		if g == "" {
			continue
		}
		for _, candidate := range []string{g, ldapFirstCN(g)} {
			if candidate == "" {
				continue
			}
			if r, ok := p.roleMap[strings.ToLower(candidate)]; ok && r > best {
				best = r
			}
		}
	}
	if best == RoleNone {
		return p.defaultRole
	}
	return best
}

// ldapFirstCN returns the value of the first CN= component of a DN, or "".
func ldapFirstCN(dn string) string {
	for _, rdn := range strings.Split(dn, ",") {
		rdn = strings.TrimSpace(rdn)
		if len(rdn) > 3 && strings.EqualFold(rdn[:3], "CN=") {
			return strings.TrimSpace(rdn[3:])
		}
	}
	return ""
}

func (p *ldapProvider) tlsConfig(serverURL string) (*tls.Config, error) {
	cfg := &tls.Config{InsecureSkipVerify: p.insecure} //nolint:gosec // opt-in via InsecureSkipVerify
	if host := ldapHost(serverURL); host != "" {
		cfg.ServerName = host
	}
	if strings.TrimSpace(p.caPEM) != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(p.caPEM)) {
			return nil, errors.New("ldap: invalid CA certificate PEM")
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}

// ldapHost extracts the hostname from an ldap(s):// URL for TLS SNI/verification.
func ldapHost(serverURL string) string {
	u, err := url.Parse(strings.TrimSpace(serverURL))
	if err != nil {
		return ""
	}
	return u.Hostname()
}

// dialOrder lists the indexes of urls to try: the one that answered last,
// then the others in their configured order.
func (p *ldapProvider) dialOrder() []int {
	n := len(p.urls)
	first := int(p.preferred.Load())
	if first < 0 || first >= n {
		first = 0
	}
	order := make([]int, 0, n)
	order = append(order, first)
	for i := 0; i < n; i++ {
		if i != first {
			order = append(order, i)
		}
	}
	if n == 0 {
		return nil
	}
	return order
}

// ldapDialTimeout bounds the TCP connect, so an unreachable server is skipped
// quickly instead of after the system's connect timeout (often minutes).
func ldapDialTimeout(opTimeout time.Duration) time.Duration {
	const max = 10 * time.Second
	if opTimeout <= 0 || opTimeout > max {
		return max
	}
	return opTimeout
}

// dial connects to the first reachable configured URL, applying StartTLS when
// requested for plain ldap:// connections.
func (p *ldapProvider) dial() (*ldap.Conn, error) {
	var lastErr error
	dialer := &net.Dialer{Timeout: ldapDialTimeout(p.timeout)}
	for _, i := range p.dialOrder() {
		u := p.urls[i]
		tlsCfg, err := p.tlsConfig(u)
		if err != nil {
			return nil, err
		}
		isLDAPS := strings.HasPrefix(strings.ToLower(u), "ldaps://")
		var conn *ldap.Conn
		if isLDAPS {
			conn, err = ldap.DialURL(u, ldap.DialWithTLSConfig(tlsCfg), ldap.DialWithDialer(dialer))
		} else {
			conn, err = ldap.DialURL(u, ldap.DialWithDialer(dialer))
		}
		if err != nil {
			lastErr = err
			continue
		}
		conn.SetTimeout(p.timeout)
		if p.startTLS && !isLDAPS {
			if err := conn.StartTLS(tlsCfg); err != nil {
				conn.Close()
				lastErr = fmt.Errorf("ldap StartTLS: %w", err)
				continue
			}
		}
		if prev := p.preferred.Swap(int32(i)); int(prev) != i {
			serverLog.Info("ldap: using another directory server", "profile", p.name, "url", u)
		}
		return conn, nil
	}
	if lastErr == nil {
		lastErr = errors.New("ldap: no server url configured")
	}
	return nil, lastErr
}

// currentLDAP returns the active LDAP authenticator (or nil) under a read lock.
func (s *apiServer) currentLDAP() ldapAuthenticator {
	s.ldapMu.RLock()
	defer s.ldapMu.RUnlock()
	if !s.ldapEnabled {
		return nil
	}
	return s.ldap
}

// reloadLDAPFromStore rebuilds the LDAP provider from the persisted config in
// the user database. A nil/disabled config disables LDAP. No-op when LDAP is
// managed by flags.
func (s *apiServer) reloadLDAPFromStore(ctx context.Context) error {
	if s.ldapFromFlags || s.users == nil {
		return nil
	}
	cfg := s.users.getLDAP()
	prov, enabled, err := buildLDAPRouter(cfg)
	if err != nil {
		return err
	}
	s.ldapMu.Lock()
	if enabled {
		s.ldap = prov
	} else {
		s.ldap = nil
	}
	s.ldapEnabled = enabled
	s.ldapMu.Unlock()
	return nil
}

// validate performs a live connectivity check without any end-user credentials:
// it dials the directory, binds the service account (when configured), and runs
// a base-scoped search of the configured base DN. It surfaces the underlying
// directory error verbatim so the admin gets an actionable message on save
// (wrong scheme/port, bad bind credentials, invalid base DN, TLS trust, etc.).
func (p *ldapProvider) validate() error {
	conn, err := p.dial()
	if err != nil {
		return fmt.Errorf("connect to %s: %w", strings.Join(p.urls, ", "), err)
	}
	defer conn.Close()

	if p.bindDN != "" {
		if err := conn.Bind(p.bindDN, p.bindPassword); err != nil {
			return fmt.Errorf("service-account bind as %q failed: %w", p.bindDN, err)
		}
	}

	// A base-scoped read of the search base proves the base DN is valid and
	// reachable for the (service) account. Reuse the configured timeout.
	req := ldap.NewSearchRequest(
		p.baseDN,
		ldap.ScopeBaseObject, ldap.NeverDerefAliases, 1, int(p.timeout.Seconds()), false,
		"(objectClass=*)",
		[]string{"dn"},
		nil,
	)
	if _, err := conn.Search(req); err != nil {
		return fmt.Errorf("search base %q is not reachable: %w", p.baseDN, err)
	}
	return nil
}

// searchDirectory binds the service account and substring-searches the base DN
// for groups and/or users matching query, for admin type-ahead when assigning
// AD principals to cluster groups.
func (p *ldapProvider) searchDirectory(query, kind string, limit int) ([]directoryEntry, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, nil
	}
	if limit <= 0 || limit > 50 {
		limit = 25
	}
	conn, err := p.dial()
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", strings.Join(p.urls, ", "), err)
	}
	defer conn.Close()
	if p.bindDN != "" {
		if err := conn.Bind(p.bindDN, p.bindPassword); err != nil {
			return nil, fmt.Errorf("service-account bind as %q failed: %w", p.bindDN, err)
		}
	}

	esc := ldap.EscapeFilter(query)
	groupFilter := fmt.Sprintf("(&(objectClass=group)(|(cn=*%[1]s*)(sAMAccountName=*%[1]s*)))", esc)
	// objectCategory=person keeps computer accounts (also objectClass=user) out.
	userFilter := fmt.Sprintf("(&(objectCategory=person)(objectClass=user)(|(cn=*%[1]s*)(sAMAccountName=*%[1]s*)(displayName=*%[1]s*)(userPrincipalName=*%[1]s*)))", esc)
	var filter string
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "group":
		filter = groupFilter
	case "user":
		filter = userFilter
	default:
		filter = "(|" + groupFilter + userFilter + ")"
	}

	req := ldap.NewSearchRequest(
		p.baseDN,
		ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, limit, int(p.timeout.Seconds()), false,
		filter,
		[]string{"dn", "cn", "sAMAccountName", "displayName", "userPrincipalName", "objectClass"},
		nil,
	)
	res, err := conn.Search(req)
	if err != nil {
		// AD returns "size limit exceeded" (code 4) when more matches exist than
		// the cap; the partial results are still usable for type-ahead.
		if ldap.IsErrorWithCode(err, ldap.LDAPResultSizeLimitExceeded) && res != nil {
			// fall through with the partial result set
		} else {
			return nil, fmt.Errorf("ldap search: %w", err)
		}
	}
	out := make([]directoryEntry, 0, len(res.Entries))
	for _, e := range res.Entries {
		isGroup := false
		for _, oc := range e.GetAttributeValues("objectClass") {
			if strings.EqualFold(oc, "group") {
				isGroup = true
				break
			}
		}
		cn := strings.TrimSpace(e.GetAttributeValue("cn"))
		display := strings.TrimSpace(e.GetAttributeValue("displayName"))
		sam := strings.TrimSpace(e.GetAttributeValue("sAMAccountName"))
		upn := strings.TrimSpace(e.GetAttributeValue("userPrincipalName"))
		name := display
		if name == "" {
			name = cn
		}
		if name == "" {
			name = sam
		}
		if isGroup {
			out = append(out, directoryEntry{Type: "group", Value: e.DN, Name: name, DN: e.DN})
		} else {
			value := sam
			if value == "" {
				value = upn
			}
			if value == "" {
				value = e.DN
			}
			out = append(out, directoryEntry{Type: "user", Value: value, Name: name, DN: e.DN, UPN: upn})
		}
	}
	return out, nil
}

// authenticate binds the service account, finds the user, then re-binds as that
// user to verify the password, finally mapping group membership to a role.
func (p *ldapProvider) authenticate(username, password string) (Role, string, []string, bool, error) {
	r, ok, err := p.lookup(username, password)
	if err != nil || !ok {
		return RoleNone, "", nil, false, err
	}
	return r.role, r.name, r.groups, true, nil
}

// ldapUserBindIsOperational reports whether a failed bind as the user is a
// failure to ask the directory (connection lost, server busy or unavailable,
// malformed reply) rather than the directory refusing the credentials.
func ldapUserBindIsOperational(err error) bool {
	if err == nil {
		return false
	}
	var le *ldap.Error
	if !errors.As(err, &le) {
		return true // not an LDAP result: an I/O or protocol failure
	}
	switch le.ResultCode {
	case ldap.ErrorNetwork, ldap.ErrorUnexpectedResponse,
		ldap.LDAPResultBusy, ldap.LDAPResultUnavailable, ldap.LDAPResultTimeLimitExceeded:
		return true
	}
	return false
}

// ldapLookupResult is a verified directory user: name is the username
// attribute's value (the canonical name of a default-profile user), upn the
// userPrincipalName (the canonical name of a named-profile user).
type ldapLookupResult struct {
	role   Role
	name   string
	upn    string
	groups []string
	// found is true when the directory has the user, even if the password
	// was wrong; ordered short-name lookup moves on only when it is false.
	found bool
}

// lookup verifies username/password against this one directory. ok is false
// for an unknown user or wrong password (err nil); err is an operational
// failure.
func (p *ldapProvider) lookup(username, password string) (ldapLookupResult, bool, error) {
	username = strings.TrimSpace(username)
	// Reject empty credentials before binding: an empty password is an
	// anonymous bind in LDAP and would otherwise look like a successful auth.
	if username == "" || password == "" {
		return ldapLookupResult{}, false, nil
	}
	if p.lookupOverride != nil {
		return p.lookupOverride(username, password)
	}
	started := time.Now()
	conn, err := p.dial()
	if err != nil {
		serverLog.Warn("ldap: could not connect", "subsystem", "ldap", "urls", strings.Join(p.urls, ","), "error", err.Error())
		return ldapLookupResult{}, false, err
	}
	defer conn.Close()

	// Bind the read-only service account (or anonymously when no bind DN set).
	if p.bindDN != "" {
		if err := conn.Bind(p.bindDN, p.bindPassword); err != nil {
			serverLog.Warn("ldap: service-account bind failed", "subsystem", "ldap", "bind_dn", p.bindDN, "error", err.Error())
			return ldapLookupResult{}, false, fmt.Errorf("ldap bind (service account): %w", err)
		}
	}

	filter := strings.ReplaceAll(p.userFilter, "%s", ldap.EscapeFilter(username))
	req := ldap.NewSearchRequest(
		p.baseDN,
		ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 2, int(p.timeout.Seconds()), false,
		filter,
		[]string{"dn", p.usernameAttr, p.groupAttr, "userPrincipalName"},
		nil,
	)
	res, err := conn.Search(req)
	if err != nil {
		serverLog.Warn("ldap: user search failed", "subsystem", "ldap", "base_dn", p.baseDN, "error", err.Error())
		return ldapLookupResult{}, false, fmt.Errorf("ldap search: %w", err)
	}
	if len(res.Entries) == 0 {
		serverLog.Debug("ldap: user not found", "subsystem", "ldap", "username", username, "base_dn", p.baseDN, "filter", p.userFilter)
		return ldapLookupResult{}, false, nil // unknown user
	}
	if len(res.Entries) > 1 {
		serverLog.Warn("ldap: user filter matched several entries", "subsystem", "ldap", "username", username, "matches", len(res.Entries))
		return ldapLookupResult{}, false, fmt.Errorf("ldap search for %q matched %d entries (tighten user_filter)", username, len(res.Entries))
	}
	entry := res.Entries[0]

	// Verify the password by re-binding as the located user DN.
	if err := conn.Bind(entry.DN, password); err != nil {
		if ldapUserBindIsOperational(err) {
			// The directory did not judge the password (network drop,
			// busy or unavailable server): not a wrong password, so it
			// must not count toward the account lockout.
			serverLog.Warn("ldap: user bind failed for a non-credential reason", "subsystem", "ldap", "username", username, "user_dn", entry.DN, "error", err.Error())
			return ldapLookupResult{}, false, fmt.Errorf("ldap bind (user): %w", err)
		}
		// Wrong password, or a locked/disabled/expired account; the result
		// code and the server's diagnostic say which (AD: "data 52e" = bad
		// password, "775" = locked, "533" = disabled, "532" = expired).
		serverLog.Info("ldap: user bind rejected", "subsystem", "ldap", "username", username, "user_dn", entry.DN, "error", err.Error())
		return ldapLookupResult{found: true}, false, nil
	}
	serverLog.Debug("ldap: user authenticated", "subsystem", "ldap", "username", username, "groups", len(entry.GetAttributeValues(p.groupAttr)), "elapsed_ms", time.Since(started).Milliseconds())

	canonical := strings.TrimSpace(entry.GetAttributeValue(p.usernameAttr))
	if canonical == "" {
		canonical = username
	}
	groups := entry.GetAttributeValues(p.groupAttr)
	return ldapLookupResult{
		role:   p.roleFromGroups(groups),
		name:   canonical,
		upn:    strings.TrimSpace(entry.GetAttributeValue("userPrincipalName")),
		groups: groups,
		found:  true,
	}, true, nil
}
