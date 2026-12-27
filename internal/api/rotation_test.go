package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAdminRotationRevokesOldTokens(t *testing.T) {
	opts := HandlerOptions{Store: NewOrderStore(), JWTKey: make([]byte, 32), AdminToken: "old-admin"}
	login := func(h http.Handler, secret string) Actor {
		req := httptest.NewRequest("POST", "/api/auth/admin", nil)
		req.Header.Set("X-Admin-Token", secret)
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		var a Actor
		if res.Code != 200 || json.Unmarshal(res.Body.Bytes(), &a) != nil || a.Token == "" {
			t.Fatal("admin login failed")
		}
		return a
	}
	old := login(NewHandler(opts), opts.AdminToken)
	opts.AdminToken = "rotated-admin"
	current := NewHandler(opts)
	fresh := login(current, opts.AdminToken)
	for _, path := range []string{"/api/auth/refresh", "/api/admin/customers"} {
		for _, a := range []Actor{old, fresh} {
			req := httptest.NewRequest("POST", path, nil)
			req.Header.Set("Authorization", "Bearer "+a.Token)
			res := httptest.NewRecorder()
			current.ServeHTTP(res, req)
			if a == old && res.Code != 401 || a == fresh && res.Code/100 != 2 {
				t.Fatalf("%s status %d", path, res.Code)
			}
		}
	}
}
