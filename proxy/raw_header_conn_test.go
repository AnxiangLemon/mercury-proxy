package proxy

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func TestSplicerFollowsFramingWithoutChangingBytes(t *testing.T) {
	nested := "GET /fake HTTP/1.1\r\nx-fake: 1\r\n\r\n"
	requests := []string{
		"POST /a HTTP/1.1\r\nhost: a\r\nx-first: 1\r\nContent-Length: 1\r\n\r\nx",
		fmt.Sprintf("\r\nPROPFIND /b HTTP/1.1\r\nx-nested: 1\r\ncontent-length: %d\r\n\r\n%s", len(nested), nested),
		fmt.Sprintf("POST /c HTTP/1.1\r\nx-chunked: 1\r\ntransfer-encoding: chunked\r\n\r\n%x;ext=1\r\n%s\r\n1\r\nz\r\n0\r\nx-trailer: GET / HTTP/1.1\r\n\r\n", len(nested), nested),
		"GET /d HTTP/1.1\r\nUpgrade: h2c\r\nx-h2c: 1\r\n\r\n",
		"GET /e HTTP/1.1\r\nx-ws: 1\r\nUpgrade: websocket\r\n\r\n" + nested,
	}
	stream := strings.Join(requests, "")
	want := "x-first x-nested x-chunked x-h2c x-ws"
	for name, reader := range map[string]io.Reader{
		"whole": strings.NewReader(stream), "byte by byte": iotest.OneByteReader(strings.NewReader(stream)),
	} {
		var seen []string
		s := &http1HeaderSplicer{br: bufio.NewReader(reader), onCapture: func(fields []RawHeaderField) {
			for _, f := range fields {
				if strings.HasPrefix(f.Name, "x-") {
					seen = append(seen, f.Name)
				}
			}
		}}
		got, err := io.ReadAll(s)
		if err != nil || string(got) != stream {
			t.Errorf("%s: stream changed (%v): %q", name, err, got)
		}
		if strings.Join(seen, " ") != want {
			t.Errorf("%s: captured %v", name, seen)
		}
	}
}

func TestSplicerKeepsPartialHeadOnTimeout(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	conn := wrapRawHeaderCapture(server, nil)
	buf := make([]byte, 64)
	go func() { _, _ = client.Write([]byte("GET / HT")) }()
	n, err := conn.Read(buf)
	if err != nil || string(buf[:n]) != "GET / HT" {
		t.Fatalf("partial head must be handed on: %q, %v", buf[:n], err)
	}
	_ = server.SetReadDeadline(time.Now())
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("deadline must interrupt the read")
	}
	_ = server.SetReadDeadline(time.Time{})
	go func() { _, _ = client.Write([]byte("TP/1.1\r\n\r\n")) }()
	if n, err := conn.Read(buf); err != nil || string(buf[:n]) != "TP/1.1\r\n\r\n" {
		t.Fatalf("rest of head = %q, %v", buf[:n], err)
	}
}

// hostAddon sends the Host named by the request's X-Set-Host header.
type hostAddon struct{ BaseAddon }

func (*hostAddon) Requestheaders(f *Flow) {
	if host := f.Request.Header.Get("X-Set-Host"); host != "" {
		f.Request.Header.Set("Host", host)
	}
	if target := f.Request.Header.Get("X-Set-Target"); target != "" {
		f.Request.URL.Host = target
	}
}

func TestSmallBodiesAndHostOverride(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/unread" {
			return
		}
		body, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "%s|%s|%s", r.Proto, r.Host, body)
	})
	plain := httptest.NewServer(handler)
	defer plain.Close()
	secure := httptest.NewTLSServer(handler)
	defer secure.Close()
	h2 := httptest.NewUnstartedServer(handler)
	h2.EnableHTTP2 = true
	h2.StartTLS()
	defer h2.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	handleError(t, err)
	addr := ln.Addr().String()
	ln.Close()
	p, err := NewProxy(&Options{Addr: addr, SslInsecure: true, CaRootPath: t.TempDir()})
	handleError(t, err)
	p.AddAddon(&hostAddon{})
	p.SetUpstreamProxy(func(*http.Request) (*url.URL, error) { return nil, nil })
	go p.Start()
	defer p.Close()
	for range 100 {
		if conn, err := net.Dial("tcp", addr); err == nil {
			conn.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	transport := &http.Transport{
		Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr}), ForceAttemptHTTP2: true,
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}

	for range 30 {
		resp, err := client.Post(secure.URL+"/unread", "text/plain", strings.NewReader("small"))
		handleError(t, err)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("response lost when the server ignores the body: %d", resp.StatusCode)
		}
	}
	for _, server := range []*httptest.Server{plain, secure, h2} {
		proto, host := "HTTP/1.1", server.Listener.Addr().String()
		if server == h2 {
			proto = "HTTP/2.0"
		}
		send := func(body, setHost, target string) string {
			t.Helper()
			// io.MultiReader hides the length, so the odd sizes go out chunked
			var reader io.Reader = strings.NewReader(body)
			if len(body)%2 == 1 {
				reader = io.MultiReader(reader)
			}
			req, _ := http.NewRequest("POST", server.URL, reader)
			req.Header.Set("X-Set-Host", setHost)
			req.Header.Set("X-Set-Target", target)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("%s body %q: %v", proto, body, err)
			}
			defer resp.Body.Close()
			data, _ := io.ReadAll(resp.Body)
			return string(data)
		}
		for size := range 9 {
			body := "GET /abc"[:size]
			if got := send(body, "", ""); got != proto+"|"+host+"|"+body {
				t.Errorf("body %q = %q", body, got)
			}
		}
		if got := send("x", "virtual.test", ""); got != proto+"|virtual.test|x" {
			t.Errorf("host override = %q", got)
		}
		// A changed URL switches to the separate client; Host follows URL unless set.
		moved := strings.Replace(host, "127.0.0.1", "localhost", 1)
		if got := send("x", "", moved); !strings.HasSuffix(got, "|"+moved+"|x") {
			t.Errorf("moved target = %q", got)
		}
		if got := send("x", host, moved); !strings.HasSuffix(got, "|"+host+"|x") {
			t.Errorf("moved target with original host = %q", got)
		}
	}
}
