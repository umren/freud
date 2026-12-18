package ui

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"freud/internal/service"
)

func TestWriteServiceErrorConflict(t *testing.T) {
	rec := httptest.NewRecorder()
	writeServiceError(rec, fmt.Errorf("%w: stale sha", service.ErrConflict))
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict, got %d (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestSessionCookieSecureOnHTTPS(t *testing.T) {
	httpReq := httptest.NewRequest(http.MethodGet, "http://localhost:8080/login", nil)
	httpRec := httptest.NewRecorder()
	setSessionCookie(httpRec, httpReq, "tok-http", time.Now().Add(time.Hour))
	if cookies := httpRec.Result().Cookies(); len(cookies) != 1 || cookies[0].Secure {
		t.Fatalf("expected Secure=false over plain HTTP, got %+v", cookies)
	}

	httpsReq := httptest.NewRequest(http.MethodGet, "http://localhost:8080/login", nil)
	httpsReq.Header.Set("X-Forwarded-Proto", "https")
	httpsRec := httptest.NewRecorder()
	setSessionCookie(httpsRec, httpsReq, "tok-https", time.Now().Add(time.Hour))
	if cookies := httpsRec.Result().Cookies(); len(cookies) != 1 || !cookies[0].Secure {
		t.Fatalf("expected Secure=true when X-Forwarded-Proto=https, got %+v", cookies)
	}
}

func TestClientRateKeyProxyTrust(t *testing.T) {
	reqLoopback := httptest.NewRequest(http.MethodPost, "/login", nil)
	reqLoopback.RemoteAddr = "127.0.0.1:54321"
	reqLoopback.Header.Set("X-Forwarded-For", "203.0.113.10, 10.0.0.1")
	if got := clientRateKey(reqLoopback, "Admin"); got != "203.0.113.10:admin" {
		t.Fatalf("expected proxy IP from loopback XFF, got %q", got)
	}

	reqLoopbackRealIP := httptest.NewRequest(http.MethodPost, "/login", nil)
	reqLoopbackRealIP.RemoteAddr = "127.0.0.1:54321"
	reqLoopbackRealIP.Header.Set("X-Real-IP", "198.51.100.7")
	if got := clientRateKey(reqLoopbackRealIP, "Admin"); got != "198.51.100.7:admin" {
		t.Fatalf("expected proxy IP from loopback X-Real-IP, got %q", got)
	}

	reqPublic := httptest.NewRequest(http.MethodPost, "/login", nil)
	reqPublic.RemoteAddr = "198.51.100.99:12345"
	reqPublic.Header.Set("X-Forwarded-For", "203.0.113.55")
	if got := clientRateKey(reqPublic, "Admin"); got != "198.51.100.99:admin" {
		t.Fatalf("expected spoofed XFF ignored for public RemoteAddr, got %q", got)
	}
}
