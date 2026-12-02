package proxy

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
)

type streamRegressionAddon struct {
	BaseAddon
	ended   int
	flow    *Flow
	message chan string
}

func (a *streamRegressionAddon) Requestheaders(f *Flow) { f.UseSeparateClient = true }
func (a *streamRegressionAddon) SSEStart(f *Flow)       { a.flow = f }
func (a *streamRegressionAddon) SSEEnd(f *Flow)         { a.ended++ }
func (a *streamRegressionAddon) SSEMessage(f *Flow) {
	if a.message != nil {
		a.message <- f.SSE.Events[len(f.SSE.Events)-1].Data
	}
}

type splitSSEReader struct {
	chunks      []string
	eofWithData bool
}

func (r *splitSSEReader) Read(p []byte) (int, error) {
	if len(r.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.chunks[0])
	r.chunks[0] = r.chunks[0][n:]
	if r.chunks[0] == "" {
		r.chunks = r.chunks[1:]
	}
	if len(r.chunks) == 0 && r.eofWithData {
		return n, io.EOF
	}
	return n, nil
}

func TestSSEStreamLineEndings(t *testing.T) {
	for _, ending := range []string{"\n", "\r\n", "\r"} {
		for _, eofWithData := range []bool{false, true} {
			t.Run(strconv.Quote(ending)+"/eof="+strconv.FormatBool(eofWithData), func(t *testing.T) {
				addon := &streamRegressionAddon{}
				p := &Proxy{Addons: []Addon{addon}}
				u, _ := url.Parse("http://localhost/events")
				f := &Flow{Request: &Request{URL: u}, ConnContext: &ConnContext{proxy: p}, SSE: newSSEData()}
				text := "data:  padded " + ending + "data:" + ending + ending + "data" + ending + ending + "data: last" + ending + ending
				var chunks []string
				for _, b := range []byte(text) {
					chunks = append(chunks, string([]byte{b}))
				}
				r := newSSEReader(f, &splitSSEReader{chunks: chunks, eofWithData: eofWithData})
				var forwarded bytes.Buffer
				buf := make([]byte, 8192)
				for {
					n, err := r.Read(buf)
					forwarded.Write(buf[:n])
					if n > 0 && strings.HasSuffix(forwarded.String(), ending+ending) && ending != "\r" && len(f.SSE.Events) == 0 {
						t.Fatal("complete event must be emitted before EOF")
					}
					if err == io.EOF {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				var data []string
				for _, event := range f.SSE.Events {
					data = append(data, event.Data)
				}
				if !reflect.DeepEqual(data, []string{" padded \n", "", "last"}) {
					t.Fatalf("events=%q", data)
				}
				if forwarded.String() != text || addon.ended != 1 {
					t.Fatalf("forwarding changed or end hooks=%d", addon.ended)
				}
				_, _ = r.Read(buf)
				if addon.ended != 1 {
					t.Fatal("duplicate end hook")
				}
			})
		}
	}
}

func TestSSEStreamEOFWithFirstRead(t *testing.T) {
	addon := &streamRegressionAddon{}
	p := &Proxy{Addons: []Addon{addon}}
	u, _ := url.Parse("http://localhost/events")
	f := &Flow{Request: &Request{URL: u}, ConnContext: &ConnContext{proxy: p}, SSE: newSSEData()}
	r := newSSEReader(f, &splitSSEReader{chunks: []string{"data: tail"}, eofWithData: true})
	_, err := r.Read(make([]byte, 8192))
	if err != io.EOF || len(f.SSE.Events) != 1 || addon.ended != 1 {
		t.Fatalf("events=%d end=%d err=%v", len(f.SSE.Events), addon.ended, err)
	}
}

func encodeSSEForTest(t *testing.T, encoding string, raw []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	var w io.WriteCloser
	switch encoding {
	case "identity":
		return raw
	case "gzip":
		w = gzip.NewWriter(&out)
	case "br":
		w = brotli.NewWriter(&out)
	case "deflate":
		w = zlib.NewWriter(&out)
	case "raw-deflate":
		w, _ = flate.NewWriter(&out, flate.DefaultCompression)
	case "zstd":
		w, _ = zstd.NewWriter(&out)
	}
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestSSECompressedResponseThroughAttacker(t *testing.T) {
	for _, encoding := range []string{"identity", "gzip", "br", "deflate", "raw-deflate", "zstd", "gzip, br"} {
		t.Run(encoding, func(t *testing.T) {
			text := "data: first\r\n\r\ndata: second\r\n\r\n"
			var encoded []byte
			if encoding == "gzip, br" {
				encoded = encodeSSEForTest(t, "br", encodeSSEForTest(t, "gzip", []byte(text)))
			} else {
				encoded = encodeSSEForTest(t, encoding, []byte(text))
			}
			wireEncoding := encoding
			if encoding == "raw-deflate" {
				wireEncoding = "deflate"
			}
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "Text/Event-Stream; charset=utf-8")
				w.Header().Set("Content-Encoding", wireEncoding)
				w.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
				_, _ = w.Write(encoded)
			}))
			defer target.Close()
			addon := &streamRegressionAddon{}
			p := &Proxy{Opts: &Options{StreamLargeBodies: 1024}, Addons: []Addon{addon}}
			transport := &http.Transport{DisableCompression: true}
			defer transport.CloseIdleConnections()
			a := &attacker{proxy: p, client: &http.Client{Transport: transport}}
			req := httptest.NewRequest("POST", target.URL, strings.NewReader("request payload"))
			ctx := &ConnContext{proxy: p}
			req = req.WithContext(context.WithValue(req.Context(), connContextKey, ctx))
			out := httptest.NewRecorder()
			a.attack(out, req)
			if out.Code != 200 || !bytes.Equal(out.Body.Bytes(), encoded) {
				t.Fatalf("status=%d forwarded body differs from upstream", out.Code)
			}
			if addon.flow == nil || len(addon.flow.SSE.Events) != 2 || addon.ended != 1 {
				t.Fatal("missing SSE hooks/events")
			}
			if string(addon.flow.Request.Body) != "request payload" {
				t.Fatal("request body lost")
			}
			if out.Header().Get("Content-Encoding") != wireEncoding || out.Header().Get("Content-Length") != strconv.Itoa(len(encoded)) {
				t.Fatal("upstream response headers changed")
			}
		})
	}
}

func TestSSEInvalidCompression(t *testing.T) {
	for _, encoding := range []string{"gzip", "unsupported"} {
		response := &Response{Header: http.Header{"Content-Encoding": []string{encoding}}}
		_, closeDecoder, err := decodeSSEStream(response, strings.NewReader("invalid"))
		closeDecoder()
		if err == nil {
			t.Fatalf("encoding %q must fail", encoding)
		}
		if response.Header.Get("Content-Encoding") != encoding {
			t.Fatal("failed decoder changed headers")
		}
	}
}

func TestSSEObserverFailureDoesNotChangeForwarding(t *testing.T) {
	for _, encoding := range []string{"gzip", "unsupported"} {
		addon := &streamRegressionAddon{}
		p := &Proxy{Addons: []Addon{addon}}
		u, _ := url.Parse("http://localhost/events")
		f := &Flow{Request: &Request{URL: u}, ConnContext: &ConnContext{proxy: p}, SSE: newSSEData(), Response: &Response{Header: http.Header{"Content-Encoding": []string{encoding}}}}
		wire := "not compressed\x00data: unchanged"
		r, stop := observeSSEStream(f, strings.NewReader(wire))
		got, err := io.ReadAll(r)
		stop()
		if err != nil || string(got) != wire {
			t.Fatalf("capture failure changed forwarding: %q %v", got, err)
		}
		if f.Response.Header.Get("Content-Encoding") != encoding || addon.ended != 1 {
			t.Fatal("headers changed or missing end hook")
		}
	}
}

func TestSSEHeadersArriveBeforeCompressedBody(t *testing.T) {
	release := make(chan struct{}, 1)
	wire := encodeSSEForTest(t, "gzip", []byte("data: live\r\n\r\n"))
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write(wire)
	}))
	addon := &streamRegressionAddon{}
	p := &Proxy{Opts: &Options{StreamLargeBodies: 1024}, Addons: []Addon{addon}}
	transport := &http.Transport{DisableCompression: true}
	defer transport.CloseIdleConnections()
	a := &attacker{proxy: p, client: &http.Client{Transport: transport}}
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, _ := url.Parse(target.URL)
		r.URL = u
		r.Host = u.Host
		r = r.WithContext(context.WithValue(r.Context(), connContextKey, &ConnContext{proxy: p}))
		a.attack(w, r)
	}))
	defer func() { close(release); relay.Close(); target.Close() }()
	clientTransport := &http.Transport{DisableCompression: true}
	defer clientTransport.CloseIdleConnections()
	client := &http.Client{Transport: clientTransport, Timeout: 3 * time.Second}
	response, err := client.Get(relay.URL)
	if err != nil {
		t.Fatalf("response headers blocked on SSE body: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != 200 || response.Header.Get("Content-Encoding") != "gzip" {
		t.Fatal("upstream headers changed")
	}
	release <- struct{}{}
	got, err := io.ReadAll(response.Body)
	if err != nil || !bytes.Equal(got, wire) {
		t.Fatal("compressed bytes changed")
	}
}

func TestSSECompressedStreamEmitsBeforeEOF(t *testing.T) {
	for _, encoding := range []string{"gzip", "br", "deflate", "zstd"} {
		t.Run(encoding, func(t *testing.T) {
			reader, writer := io.Pipe()
			defer reader.Close()
			defer writer.Close()
			release := make(chan struct{})
			defer close(release)
			produced := make(chan error, 1)
			go func() {
				var compressor interface {
					io.WriteCloser
					Flush() error
				}
				switch encoding {
				case "gzip":
					compressor = gzip.NewWriter(writer)
				case "br":
					compressor = brotli.NewWriter(writer)
				case "deflate":
					compressor = zlib.NewWriter(writer)
				case "zstd":
					compressor, _ = zstd.NewWriter(writer, zstd.WithEncoderConcurrency(1))
				}
				_, err := io.WriteString(compressor, "data: live\r\n\r\n")
				if err == nil {
					err = compressor.Flush()
				}
				if err == nil {
					<-release
					err = compressor.Close()
				}
				_ = writer.CloseWithError(err)
				produced <- err
			}()
			addon := &streamRegressionAddon{message: make(chan string, 1)}
			p := &Proxy{Addons: []Addon{addon}}
			u, _ := url.Parse("http://localhost/events")
			f := &Flow{Request: &Request{URL: u}, ConnContext: &ConnContext{proxy: p}, SSE: newSSEData(), Response: &Response{Header: http.Header{"Content-Encoding": []string{encoding}}}}
			done := make(chan error, 1)
			go func() {
				observed, cleanup := observeSSEStream(f, reader)
				defer cleanup()
				_, err := io.Copy(io.Discard, observed)
				done <- err
			}()
			select {
			case data := <-addon.message:
				if data != "live" {
					t.Fatalf("event=%q", data)
				}
			case err := <-done:
				t.Fatalf("stream ended before event: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("event delayed until EOF")
			}
			// Finish the encoder only after the event has reached the hook.
			release <- struct{}{}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("decoder did not finish")
			}
			if err := <-produced; err != nil {
				t.Fatal(err)
			}
		})
	}
}
