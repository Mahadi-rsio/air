package control

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGRPCFailsClosedOnEmptyInternalToken(t *testing.T) {
	t.Setenv("AIR_ALLOW_INSECURE_NO_INTERNAL_TOKEN", "")
	cp := &ControlPlane{}
	if err := cp.authorizeGRPCContext(context.Background()); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("want Unauthenticated, got %v", err)
	}
}

func TestGRPCEmptyTokenDevOptIn(t *testing.T) {
	t.Setenv("AIR_ALLOW_INSECURE_NO_INTERNAL_TOKEN", "true")
	if err := (&ControlPlane{}).authorizeGRPCContext(context.Background()); err != nil {
		t.Fatalf("opt-in should allow: %v", err)
	}
}

func TestHTTPInternalMiddlewareEmptyToken(t *testing.T) {
	gin.SetMode(gin.TestMode)
	run := func() int {
		r := gin.New()
		r.GET("/x", (&ControlPlane{}).internalAuthMiddleware(), func(c *gin.Context) { c.Status(200) })
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/x", nil))
		return w.Code
	}
	t.Setenv("AIR_ALLOW_INSECURE_NO_INTERNAL_TOKEN", "")
	if c := run(); c != 401 {
		t.Fatalf("want 401 got %d", c)
	}
	t.Setenv("AIR_ALLOW_INSECURE_NO_INTERNAL_TOKEN", "1")
	if c := run(); c != 200 {
		t.Fatalf("opt-in want 200 got %d", c)
	}
}

func TestGetTenantRouteNilPoolReturnsError(t *testing.T) {
	cp := &ControlPlane{}
	if _, _, _, _, err := cp.GetTenantRouteAndCredentials(context.Background(), "tenant_a"); err == nil {
		t.Fatal("expected error, not panic, with nil pool")
	}
	if _, _, _, _, err := cp.GetTenantRouteAndCredentials(context.Background(), "../bad"); err == nil {
		t.Fatal("expected invalid id error")
	}
}
