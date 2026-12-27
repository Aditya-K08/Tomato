package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type identity struct {
	Role string `json:"role"`
	jwt.RegisteredClaims
}
type identityKey struct{}

func principal(r *http.Request) *identity { return r.Context().Value(identityKey{}).(*identity) }

// Binding the admin JWT to the current bootstrap secret also revokes
// outstanding admin renewals on rotation, independently of customer tokens.
func (o HandlerOptions) adminID() string {
	mac := hmac.New(sha256.New, o.JWTKey)
	mac.Write([]byte("tomato/admin/"))
	mac.Write([]byte(o.AdminToken))
	return hex.EncodeToString(mac.Sum(nil))
}

func (o HandlerOptions) issue(role string, a *Actor) error {
	now := time.Now()
	claims := identity{Role: role, RegisteredClaims: jwt.RegisteredClaims{
		Subject: a.ID, Issuer: "tomato", Audience: jwt.ClaimStrings{"tomato-api"}, ID: a.Token,
		IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(24 * time.Hour)),
	}}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(o.JWTKey)
	if err == nil {
		a.Token = token
	}
	return err
}

func (o HandlerOptions) protect(h http.HandlerFunc, roles ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		fields := strings.Fields(r.Header.Get("Authorization"))
		if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") || len(r.Header.Values("Authorization")) != 1 || len(fields[1]) > 2048 {
			writeError(w, 401, "bearer token required")
			return
		}
		claims := new(identity)
		token, err := jwt.ParseWithClaims(fields[1], claims, func(*jwt.Token) (any, error) { return o.JWTKey, nil },
			jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer("tomato"), jwt.WithAudience("tomato-api"), jwt.WithExpirationRequired(), jwt.WithIssuedAt())
		if err != nil || !token.Valid || claims.Subject == "" || claims.ID == "" {
			writeError(w, 401, "invalid or expired token")
			return
		}
		allowed := false
		for _, role := range roles {
			if role == claims.Role {
				allowed = true
			}
		}
		if !allowed {
			writeError(w, 403, "role cannot perform this action")
			return
		}
		if strings.HasPrefix(r.Pattern, "POST /api/riders/") || strings.HasPrefix(r.Pattern, "GET /api/riders/") {
			if claims.Subject != r.PathValue("id") {
				writeError(w, 403, "not your rider account")
				return
			}
		}
		// The JWT identifier is a random per-actor credential. Rotating its
		// persisted digest invalidates previously issued tokens on all replicas.
		var valid bool
		switch claims.Role {
		case "customer":
			valid, err = o.Store.AuthenticateCustomer(claims.Subject, claims.ID)
		case "restaurant":
			valid, err = o.Store.AuthenticateRestaurant(claims.Subject, claims.ID)
		case "rider":
			valid, err = o.Store.AuthenticateRider(claims.Subject, claims.ID)
		case "admin":
			valid = o.AdminToken != "" && claims.Subject == "admin" && hmac.Equal([]byte(claims.ID), []byte(o.adminID()))
		}
		if err != nil {
			writeError(w, 503, "authentication unavailable")
			return
		}
		if !valid {
			writeError(w, 401, "unknown actor")
			return
		}
		ctx, cancel := context.WithDeadline(r.Context(), claims.ExpiresAt.Time)
		defer cancel()
		h(w, r.WithContext(context.WithValue(ctx, identityKey{}, claims)))
	}
}

func (o HandlerOptions) adminLogin(w http.ResponseWriter, r *http.Request) {
	if o.AdminToken == "" || len(r.Header.Values("X-Admin-Token")) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Admin-Token")), []byte(o.AdminToken)) != 1 {
		writeError(w, 401, "invalid admin credentials")
		return
	}
	actor := Actor{ID: "admin", Token: o.adminID()}
	if o.issue("admin", &actor) != nil {
		writeError(w, 500, "could not issue token")
		return
	}
	writeJSON(w, 200, actor)
}

func (o HandlerOptions) refresh(w http.ResponseWriter, r *http.Request) {
	p := principal(r)
	actor := Actor{ID: p.Subject, Token: p.ID}
	if o.issue(p.Role, &actor) != nil {
		writeError(w, 500, "could not renew token")
		return
	}
	writeJSON(w, 200, actor)
}

func canRead(w http.ResponseWriter, r *http.Request, order Order) bool {
	p := principal(r)
	if p.Role == "admin" || p.Role == "customer" && p.Subject == order.CustomerID ||
		p.Role == "restaurant" && p.Subject == order.RestaurantID ||
		p.Role == "rider" && p.Subject == order.RiderID {
		return true
	}
	writeError(w, 403, "order access denied")
	return false
}
