package helper

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func TestSOCKS5FailureAndAuthMethods(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	greeting := make(chan []byte, 2)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			head := make([]byte, 2)
			_, _ = io.ReadFull(conn, head)
			methods := make([]byte, head[1])
			_, _ = io.ReadFull(conn, methods)
			greeting <- methods
			_, _ = conn.Write([]byte{5, 0xff}) // no acceptable method
			conn.Close()
		}
	}()
	for raw, want := range map[string][]byte{"socks5://": {0}, "socks5h://": {0}, "socks5://u:p@": {0, 2}} {
		u, _ := url.Parse(raw + ln.Addr().String())
		if conn, err := GetProxyConn(ctx, u, "example.test:80", false); err == nil || conn != nil {
			t.Fatalf("%s: conn %v, err %v", raw, conn, err)
		}
		if got := <-greeting; !bytes.Equal(got, want) {
			t.Errorf("%s offered methods %v, want %v", raw, got, want)
		}
	}
}

func TestHTTPProxyAuthUsesPlainCredentials(t *testing.T) {
	const user, pass = "a@b/c", "p:%&#?"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("Authorization", r.Header.Get("Proxy-Authorization"))
		if u, p, _ := r.BasicAuth(); u != user || p != pass {
			t.Errorf("credentials = %q %q", u, p)
		}
	}))
	defer server.Close()
	u, _ := url.Parse(server.URL)
	u.User = url.UserPassword(user, pass)
	conn, err := GetProxyConn(context.Background(), u, "example.test:443", false)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}
