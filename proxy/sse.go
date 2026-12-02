package proxy

import (
	"bufio"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

// sseReader wraps an io.Reader to parse SSE events and trigger hooks
type sseReader struct {
	flow   *Flow
	proxy  *Proxy
	reader *bufio.Reader
	buffer []byte // 当前事件累积的数据
	eof    bool
	ended  bool
	mu     sync.Mutex
}

// newSSEReader creates a new SSE reader wrapper
func newSSEReader(f *Flow, r io.Reader) io.Reader {
	return &sseReader{
		flow:   f,
		proxy:  f.ConnContext.proxy,
		reader: bufio.NewReader(r),
		buffer: make([]byte, 0, 1024),
	}
}

// Parse compressed SSE on a side stream; never rewrite the client's bytes or headers.
func observeSSEStream(f *Flow, in io.Reader) (io.Reader, func()) {
	encoding := strings.TrimSpace(f.Response.Header.Get("Content-Encoding"))
	if encoding == "" || strings.EqualFold(encoding, "identity") {
		r := newSSEReader(f, in).(*sseReader)
		return r, func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.triggerEnd()
		}
	}
	reader, writer := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer reader.Close()
		response := *f.Response
		decoded, cleanup, err := decodeSSEStream(&response, reader)
		if err != nil {
			log.Warnf("SSE capture decoder: %v", err)
			for _, addon := range f.ConnContext.proxy.Addons {
				addon.SSEEnd(f)
			}
			return
		}
		defer cleanup()
		sr := newSSEReader(f, decoded).(*sseReader)
		defer sr.triggerEnd()
		if _, err := io.Copy(io.Discard, sr); err != nil {
			log.Warnf("SSE capture decoder: %v", err)
		}
	}()
	r := &sseObserver{source: in, writer: writer}
	return r, func() {
		_ = writer.Close()
		<-done
	}
}

type sseObserver struct {
	source  io.Reader
	writer  *io.PipeWriter
	stopped bool
}

func (r *sseObserver) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	if n > 0 && !r.stopped {
		if _, captureErr := r.writer.Write(p[:n]); captureErr != nil {
			r.stopped = true
		}
	}
	if err != nil {
		if err == io.EOF {
			_ = r.writer.Close()
		} else {
			_ = r.writer.CloseWithError(err)
		}
	}
	return n, err
}

// Read implements io.Reader, parsing SSE events as data is read
func (sr *sseReader) Read(p []byte) (n int, err error) {
	sr.mu.Lock()
	defer sr.mu.Unlock()

	if sr.ended {
		return 0, io.EOF
	}

	// 从底层 reader 读取数据
	n, err = sr.reader.Read(p)
	sr.eof = err != nil
	if n > 0 {
		// 将新数据添加到 buffer
		sr.buffer = append(sr.buffer, p[:n]...)

		// 解析 buffer 中的所有完整事件
		sr.parseEvents()
	}

	if err != nil {
		// 流结束，触发 SSEEnd
		sr.parseEvents()
		sr.flushEvent() // 处理最后一个可能不完整的事件
		sr.triggerEnd()
		return n, err
	}

	return n, nil
}

// parseEvents parses SSE events from the buffer
func (sr *sseReader) parseEvents() {
	// Accept LF, CRLF and CR line endings, including split CRLF reads.
	for {
		// 查找下一个事件结束位置
		eventEnd, separatorEnd := sr.findEventEnd()
		if eventEnd == -1 {
			// 没有找到完整事件，等待更多数据
			break
		}

		// 提取一个完整的事件
		eventData := string(sr.buffer[:eventEnd])
		if len(eventData) > 0 {
			// 解析并触发事件
			sr.parseAndFlushEvent(eventData)
		}

		// 移除已处理的数据及空行。
		sr.buffer = sr.buffer[separatorEnd:]
	}
}

// findEventEnd returns the empty line's start and the next event's start.
func (sr *sseReader) findEventEnd() (int, int) {
	lineStart := 0
	for i := 0; i < len(sr.buffer); {
		if sr.buffer[i] != '\r' && sr.buffer[i] != '\n' {
			i++
			continue
		}
		end := i + 1
		if sr.buffer[i] == '\r' {
			if end == len(sr.buffer) && !sr.eof {
				return -1, -1 // CRLF may be split across reads.
			}
			if end < len(sr.buffer) && sr.buffer[end] == '\n' {
				end++
			}
		}
		if i == lineStart {
			return lineStart, end
		}
		lineStart = end
		i = end
	}
	return -1, -1
}

// parseAndFlushEvent 解析并触发一个事件
func (sr *sseReader) parseAndFlushEvent(eventData string) {
	event := sr.parseEvent(eventData)

	// 只处理有 data 字段的事件
	if hasSSEData(eventData) {
		// 保存到 Flow 中
		sr.flow.SSE.addEvent(event)

		// 触发 SSEMessage hook（通过 f.SSE.Events 访问最新事件）
		for _, addon := range sr.proxy.Addons {
			addon.SSEMessage(sr.flow)
		}
	}
}

// flushEvent 解析并触发当前缓冲区中的事件
func (sr *sseReader) flushEvent() {
	if len(sr.buffer) == 0 {
		return
	}

	// 解析事件
	event := sr.parseEvent(string(sr.buffer))

	// 只处理有 data 字段的事件
	if hasSSEData(string(sr.buffer)) {
		// 保存到 Flow 中
		sr.flow.SSE.addEvent(event)

		// 触发 SSEMessage hook（通过 f.SSE.Events 访问最新事件）
		for _, addon := range sr.proxy.Addons {
			addon.SSEMessage(sr.flow)
		}
	}

	// 清空 buffer
	sr.buffer = sr.buffer[:0]
}

// parseEvent 解析 SSE 事件文本
func (sr *sseReader) parseEvent(text string) *SSEEvent {
	event := &SSEEvent{
		Event: "message",
		Data:  "",
		Raw:   text,
		Time:  time.Now(),
	}

	// 按行解析
	lines := sseLines(text)
	data := make([]string, 0)
	for _, line := range lines {
		if line == "" {
			continue
		}

		// 跳过注释行
		if strings.HasPrefix(line, ":") {
			continue
		}

		// 解析 field: value 格式
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "data":
			// 多个 data 行用换行符连接
			data = append(data, value)
		case "event":
			event.Event = value
		case "id":
			event.ID = value
		case "retry":
			if retry, err := strconv.Atoi(value); err == nil {
				event.Retry = retry
			}
		}
	}
	event.Data = strings.Join(data, "\n")

	return event
}

func sseLines(text string) []string {
	return strings.Split(strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\r", "\n"), "\n")
}

func hasSSEData(text string) bool {
	for _, line := range sseLines(text) {
		field, _, _ := strings.Cut(line, ":")
		if field == "data" {
			return true
		}
	}
	return false
}

// triggerEnd 触发 SSE 结束 hook
func (sr *sseReader) triggerEnd() {
	if sr.ended {
		return
	}

	sr.ended = true

	for _, addon := range sr.proxy.Addons {
		addon.SSEEnd(sr.flow)
	}

	log.Debugf("SSE stream ended for %s", sr.flow.Request.URL.String())
}
