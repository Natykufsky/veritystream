// Package verityiam maps VerityIAM sessions into VerityStream support identities without
// importing VerityIAM, keeping the streaming core dependency-light.
package verityiam

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/Natykufsky/veritystream"
)

// ErrSessionUnavailable is returned when the request has no VerityIAM session.
var ErrSessionUnavailable = errors.New("verityiam: no authenticated session in context")

// Session is the subset of iam.SessionContext needed for support authorization.
type Session struct {
	UserID          string
	Email           string
	IsPlatformAdmin bool
	TenantID        string
	RoleKey         string
	Permissions     []string
}

// SessionLookup extracts a VerityIAM session from a request context. Hosts should implement
// this with iam.SessionFromContext from github.com/Natykufsky/verity-iam.
type SessionLookup func(context.Context) (Session, bool)

// IdentityResolver builds a VerityStream identity resolver from a VerityIAM session lookup.
func IdentityResolver(lookup SessionLookup) veritystream.SupportIdentityResolver {
	return func(r *http.Request) (veritystream.Identity, error) {
		if lookup == nil {
			return veritystream.Identity{}, ErrSessionUnavailable
		}
		session, ok := lookup(r.Context())
		if !ok {
			return veritystream.Identity{}, ErrSessionUnavailable
		}
		return IdentityFromSession(session)
	}
}

// IdentityFromSession maps a VerityIAM session into a VerityStream support identity.
func IdentityFromSession(session Session) (veritystream.Identity, error) {
	session.UserID = strings.TrimSpace(session.UserID)
	if session.UserID == "" {
		return veritystream.Identity{}, ErrSessionUnavailable
	}
	role := supportRole(session)
	metadata := map[string]string{
		veritystream.IdentityRoleKey:   role,
		veritystream.IdentityTenantKey: strings.TrimSpace(session.TenantID),
		"user_id":                      session.UserID,
		"iam_role_key":                 strings.TrimSpace(session.RoleKey),
	}
	if email := strings.TrimSpace(session.Email); email != "" {
		metadata["email"] = email
	}
	if len(session.Permissions) > 0 {
		metadata["permissions"] = strings.Join(session.Permissions, ",")
	}
	return veritystream.Identity{
		ClientID:   session.UserID,
		SenderName: firstNonEmpty(session.Email, session.UserID),
		RoomID:     "",
		Metadata:   metadata,
	}, nil
}

func supportRole(session Session) string {
	if session.IsPlatformAdmin {
		return veritystream.RoleAdmin
	}
	role := strings.ToLower(strings.TrimSpace(session.RoleKey))
	switch {
	case role == "", role == veritystream.RoleCustomer:
		return veritystream.RoleCustomer
	case role == veritystream.RoleAdmin || role == "owner" || strings.Contains(role, "admin"):
		return veritystream.RoleAdmin
	case role == veritystream.RoleAgent || role == "support" || role == "staff" || strings.Contains(role, "agent") || strings.Contains(role, "support"):
		return veritystream.RoleAgent
	case role == veritystream.RoleBot:
		return veritystream.RoleBot
	default:
		return veritystream.RoleCustomer
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
