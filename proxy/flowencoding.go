package proxy

import (
	"bufio"
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
	log "github.com/sirupsen/logrus"
)

// Decode the capture copy; the forwarded response keeps its original encoding.
func decodeSSEStream(response *Response, in io.Reader) (io.Reader, func(), error) {
	encodings := strings.Split(strings.ToLower(response.Header.Get("Content-Encoding")), ",")
	for _, encoding := range encodings {
		switch strings.TrimSpace(encoding) {
		case "", "identity", "gzip", "br", "deflate", "zstd":
		default:
			return nil, func() {}, errEncodingNotSupport
		}
	}
	var closers []func()
	cleanup := func() {
		for _, closer := range slices.Backward(closers) {
			closer()
		}
	}
	decoded := false
	for _, encoding := range slices.Backward(encodings) {
		switch strings.TrimSpace(encoding) {
		case "", "identity":
			continue
		case "gzip":
			r, err := gzip.NewReader(in)
			if err != nil {
				cleanup()
				return nil, func() {}, err
			}
			in = r
			closers = append(closers, func() { _ = r.Close() })
		case "br":
			in = brotli.NewReader(in)
		case "deflate":
			buffered := bufio.NewReader(in)
			header, _ := buffered.Peek(2)
			var r io.ReadCloser
			if len(header) == 2 && header[0]&0x0f == 8 && (int(header[0])*256+int(header[1]))%31 == 0 {
				var err error
				r, err = zlib.NewReader(buffered)
				if err != nil {
					cleanup()
					return nil, func() {}, err
				}
			} else {
				r = flate.NewReader(buffered)
			}
			in = r
			closers = append(closers, func() { _ = r.Close() })
		case "zstd":
			r, err := zstd.NewReader(in, zstd.WithDecoderConcurrency(1))
			if err != nil {
				cleanup()
				return nil, func() {}, err
			}
			in = r
			closers = append(closers, r.Close)
		}
		decoded = true
	}
	if decoded {
		response.Header = response.Header.Clone()
		response.Header.Del("Content-Encoding")
		response.Header.Del("Content-Length")
	}
	return in, cleanup, nil
}

var errEncodingNotSupport = errors.New("content-encoding not support")

var textContentTypes = []string{
	"text",
	"javascript",
	"json",
}

func (r *Response) IsTextContentType() bool {
	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		return false
	}
	for _, substr := range textContentTypes {
		if strings.Contains(contentType, substr) {
			return true
		}
	}
	return false
}

func (req *Request) DecodedBody() ([]byte, error) {
	if len(req.Body) == 0 {
		return req.Body, nil
	}

	enc := req.Header.Get("Content-Encoding")
	if enc == "" || enc == "identity" {
		return req.Body, nil
	}

	decodedBody, decodedErr := decode(enc, req.Body)
	if decodedErr != nil {
		log.Error(decodedErr)
		return nil, decodedErr
	}

	return decodedBody, nil
}

func (r *Response) DecodedBody() ([]byte, error) {
	if len(r.Body) == 0 {
		return r.Body, nil
	}

	enc := r.Header.Get("Content-Encoding")
	if enc == "" || enc == "identity" {
		return r.Body, nil
	}

	decodedBody, decodedErr := decode(enc, r.Body)
	if decodedErr != nil {
		log.Error(decodedErr)
		return nil, decodedErr
	}

	return decodedBody, nil
}

func (r *Response) ReplaceToDecodedBody() {
	body, err := r.DecodedBody()
	if err != nil {
		return
	}

	r.Body = body
	r.Header.Del("Content-Encoding")
	r.Header.Set("Content-Length", strconv.Itoa(len(body)))
	r.Header.Del("Transfer-Encoding")
}

func decode(enc string, body []byte) ([]byte, error) {
	if enc == "gzip" {
		dreader, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		buf := bytes.NewBuffer(make([]byte, 0))
		_, err = io.Copy(buf, dreader)
		if err != nil {
			return nil, err
		}
		err = dreader.Close()
		if err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	} else if enc == "br" {
		dreader := brotli.NewReader(bytes.NewReader(body))
		buf := bytes.NewBuffer(make([]byte, 0))
		_, err := io.Copy(buf, dreader)
		if err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	} else if enc == "deflate" {
		dreader := flate.NewReader(bytes.NewReader(body))
		buf := bytes.NewBuffer(make([]byte, 0))
		_, err := io.Copy(buf, dreader)
		if err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	} else if enc == "zstd" {
		dreader, err := zstd.NewReader(bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		buf := bytes.NewBuffer(make([]byte, 0))
		_, err = io.Copy(buf, dreader)
		if err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}

	return nil, errEncodingNotSupport
}
