package proxy

import (
	"bufio"
	"bytes"
	"net"
	"strconv"
	"strings"
)

// RawHeaderField is one header line exactly as received on the wire (name casing preserved).
type RawHeaderField struct {
	Name  string
	Value string
}

type splicerState int

const (
	stateHead        splicerState = iota // request line and headers
	stateBody                            // Content-Length body, or chunk data with its CRLF
	stateChunkSize                       // chunk-size line
	stateTrailer                         // trailer section after the last chunk
	statePassthrough                     // no longer HTTP/1.x requests (tunnel, WebSocket, unknown)
)

const maxRawHeaderBytes = 1 << 20

// http1HeaderSplicer records request headers as they pass by. It follows message
// framing but only observes: bytes are handed on as soon as they arrive, so it never
// waits for more data than the caller does and never drops any.
type http1HeaderSplicer struct {
	br        *bufio.Reader
	onCapture func([]RawHeaderField)

	state     splicerState
	afterBody splicerState
	remaining int64  // bytes left in stateBody
	buf       []byte // current head, chunk-size line or trailer
	lineStart int    // start of the current line in buf
}

func (s *http1HeaderSplicer) Read(p []byte) (int, error) {
	if len(p) == 0 || s.state == statePassthrough {
		return s.br.Read(p)
	}
	if s.state == stateBody {
		n, err := s.br.Read(p[:min(int64(len(p)), s.remaining)])
		if s.remaining -= int64(n); s.remaining == 0 {
			s.state = s.afterBody
		}
		return n, err
	}
	if _, err := s.br.Peek(1); err != nil {
		return 0, err
	}
	data, _ := s.br.Peek(min(len(p), s.br.Buffered()))
	n := copy(p, data[:s.observe(data)])
	_, _ = s.br.Discard(n)
	return n, nil
}

// observe consumes data line by line and stops where the state changes, so one Read
// never spans two requests.
func (s *http1HeaderSplicer) observe(data []byte) int {
	n := 0
	for n < len(data) {
		end := bytes.IndexByte(data[n:], '\n') + 1
		if end == 0 {
			s.buf = append(s.buf, data[n:]...)
			n = len(data)
		} else {
			s.buf = append(s.buf, data[n:n+end]...)
			n += end
			line := bytes.TrimSuffix(s.buf[s.lineStart:len(s.buf)-1], []byte{'\r'})
			s.lineStart = len(s.buf)
			if s.endLine(line) {
				return n
			}
		}
		if len(s.buf) > maxRawHeaderBytes {
			s.enter(statePassthrough)
			return n
		}
	}
	return n
}

func (s *http1HeaderSplicer) enter(state splicerState) {
	s.state, s.buf, s.lineStart = state, s.buf[:0], 0
	if state == statePassthrough {
		s.buf = nil
	}
}

func (s *http1HeaderSplicer) enterBody(size int64, next splicerState) {
	s.enter(stateBody)
	s.remaining, s.afterBody = size, next
}

// endLine handles one complete line and reports whether the state changed.
func (s *http1HeaderSplicer) endLine(line []byte) bool {
	switch s.state {
	case stateChunkSize:
		digits, _, _ := bytes.Cut(line, []byte{';'})
		size, err := strconv.ParseUint(string(bytes.TrimSpace(digits)), 16, 62)
		switch {
		case err != nil:
			s.enter(statePassthrough)
		case size == 0:
			s.enter(stateTrailer)
		default:
			s.enterBody(int64(size)+2, stateChunkSize)
		}
		return true
	case stateTrailer:
		if len(line) == 0 {
			s.enter(stateHead)
			return true
		}
	case stateHead:
		if len(line) > 0 {
			return false
		}
		if len(bytes.Trim(s.buf, "\r\n")) == 0 {
			s.enter(stateHead) // blank lines before the request line
			return false
		}
		s.endHead()
		return true
	}
	return false
}

func (s *http1HeaderSplicer) endHead() {
	requestLine, _, _ := bytes.Cut(s.buf, []byte{'\n'})
	if !bytes.Contains(requestLine, []byte(" HTTP/1.")) {
		s.enter(statePassthrough)
		return
	}
	fields := parseRawHeaderFields(s.buf)
	if s.onCapture != nil {
		s.onCapture(fields)
	}
	if bytes.HasPrefix(requestLine, []byte("CONNECT ")) {
		s.enter(statePassthrough)
		return
	}
	var length int64
	chunked := false
	for _, f := range fields {
		switch strings.ToLower(f.Name) {
		case "upgrade":
			// Other upgrades (e.g. h2c offers) are never accepted, so HTTP/1.1 continues.
			if strings.Contains(strings.ToLower(f.Value), "websocket") {
				s.enter(statePassthrough)
				return
			}
		case "transfer-encoding":
			chunked = chunked || strings.Contains(strings.ToLower(f.Value), "chunked")
		case "content-length":
			n, err := strconv.ParseInt(strings.TrimSpace(f.Value), 10, 64)
			if err != nil || n < 0 {
				s.enter(statePassthrough)
				return
			}
			length = n
		}
	}
	switch {
	case chunked:
		s.enter(stateChunkSize)
	case length > 0:
		s.enterBody(length, stateHead)
	default:
		s.enter(stateHead)
	}
}

func parseRawHeaderFields(block []byte) []RawHeaderField {
	// Split on \n; tolerate \r\n
	lines := bytes.Split(block, []byte{'\n'})
	out := make([]RawHeaderField, 0, len(lines))
	for i, line := range lines {
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if i == 0 {
			continue // request line
		}
		if len(line) == 0 {
			break
		}
		idx := bytes.IndexByte(line, ':')
		if idx <= 0 {
			continue
		}
		name := string(bytes.TrimSpace(line[:idx]))
		val := string(bytes.TrimLeft(line[idx+1:], " \t"))
		if name == "" {
			continue
		}
		out = append(out, RawHeaderField{Name: name, Value: val})
	}
	return out
}

// rawHeaderCaptureConn wraps a conn (e.g. TLS) and records original HTTP/1.1 header names.
type rawHeaderCaptureConn struct {
	net.Conn
	splicer http1HeaderSplicer
}

func wrapRawHeaderCapture(c net.Conn, connCtx *ConnContext) net.Conn {
	if c == nil {
		return nil
	}
	if _, ok := c.(*rawHeaderCaptureConn); ok {
		return c
	}
	rc := &rawHeaderCaptureConn{Conn: c}
	rc.splicer = http1HeaderSplicer{
		br: bufio.NewReader(c),
		onCapture: func(fields []RawHeaderField) {
			if connCtx != nil {
				connCtx.setRawRequestHeaders(fields)
			}
		},
	}
	return rc
}

func (c *rawHeaderCaptureConn) Read(p []byte) (int, error) {
	return c.splicer.Read(p)
}

func (c *ConnContext) setRawRequestHeaders(fields []RawHeaderField) {
	c.rawHeadersMu.Lock()
	c.rawRequestHeaders = fields
	c.rawHeadersMu.Unlock()
}

func (c *ConnContext) takeRawRequestHeaders() []RawHeaderField {
	c.rawHeadersMu.Lock()
	h := c.rawRequestHeaders
	c.rawRequestHeaders = nil
	c.rawHeadersMu.Unlock()
	return h
}
