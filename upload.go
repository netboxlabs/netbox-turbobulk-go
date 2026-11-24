package turbobulk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"path/filepath"
	"strings"
)

// formField is one multipart form value. A slice rather than a map so repeated
// keys (conflict_fields, key_fields) keep their order.
type formField struct {
	Name  string
	Value string
}

// uploadSource is the data file being submitted. size is -1 when the length is
// not known ahead of time, in which case the request is sent chunked.
type uploadSource struct {
	filename string
	size     int64
	reader   io.Reader
	closer   io.Closer
}

// Close releases the underlying file, if any.
func (u *uploadSource) Close() error {
	if u == nil || u.closer == nil {
		return nil
	}
	return u.closer.Close()
}

// openUpload resolves a request's DataPath/Data pair into an upload source.
func openUpload(path string, data io.Reader, filename string, size int64) (*uploadSource, error) {
	switch {
	case path != "" && data != nil:
		return nil, errorf("set either DataPath or Data, not both")

	case path != "":
		file, err := os.Open(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, wrapErrorf(err, "data file not found: %s", path)
			}
			return nil, wrapErrorf(err, "opening data file %s", path)
		}
		info, err := file.Stat()
		if err != nil {
			_ = file.Close()
			return nil, wrapErrorf(err, "inspecting data file %s", path)
		}
		if info.IsDir() {
			_ = file.Close()
			return nil, errorf("data path %s is a directory", path)
		}
		name := filename
		if name == "" {
			name = filepath.Base(path)
		}
		return &uploadSource{filename: name, size: info.Size(), reader: file, closer: file}, nil

	case data != nil:
		if filename == "" {
			return nil, errorf("Filename is required when uploading from Data: the server detects the format from the extension (.jsonl, .jsonl.gz or .parquet)")
		}
		known := size
		if known <= 0 {
			known = readerSize(data)
		}
		src := &uploadSource{filename: filename, size: known, reader: data}
		if closer, ok := data.(io.Closer); ok {
			src.closer = closer
		}
		return src, nil

	default:
		return nil, errorf("DataPath or Data is required")
	}
}

// readerSize reports the remaining length of r, or -1 when it cannot be
// determined without consuming the reader.
func readerSize(r io.Reader) int64 {
	switch v := r.(type) {
	case *os.File:
		info, err := v.Stat()
		if err != nil || !info.Mode().IsRegular() {
			return -1
		}
		offset, err := v.Seek(0, io.SeekCurrent)
		if err != nil {
			return -1
		}
		return info.Size() - offset
	case interface{ Len() int }: // *bytes.Buffer, *bytes.Reader, *strings.Reader
		return int64(v.Len())
	default:
		return -1
	}
}

// buildMultipart assembles a multipart/form-data body that streams the file
// contents rather than buffering them. Everything except the file bytes goes
// into a small header buffer, so the exact Content-Length is known whenever the
// source size is.
func buildMultipart(fields []formField, src *uploadSource) (body io.Reader, contentType string, length int64, err error) {
	var head bytes.Buffer
	writer := multipart.NewWriter(&head)

	for _, field := range fields {
		if err := writer.WriteField(field.Name, field.Value); err != nil {
			return nil, "", 0, wrapErrorf(err, "encoding form field %q", field.Name)
		}
	}

	header := textproto.MIMEHeader{}
	header.Set("Content-Disposition",
		fmt.Sprintf(`form-data; name="file"; filename="%s"`, escapeQuotes(src.filename)))
	header.Set("Content-Type", "application/octet-stream")
	if _, err := writer.CreatePart(header); err != nil {
		return nil, "", 0, wrapErrorf(err, "encoding file part")
	}

	tail := "\r\n--" + writer.Boundary() + "--\r\n"

	body = io.MultiReader(bytes.NewReader(head.Bytes()), src.reader, strings.NewReader(tail))
	length = -1
	if src.size >= 0 {
		length = int64(head.Len()) + src.size + int64(len(tail))
	}
	return body, writer.FormDataContentType(), length, nil
}

// submitFileJob posts a multipart job submission and decodes the response.
// Uploads are sent exactly once; see [RetryPolicy].
func (c *Client) submitFileJob(ctx context.Context, path string, fields []formField, src *uploadSource) (*Job, error) {
	body, contentType, length, err := buildMultipart(fields, src)
	if err != nil {
		return nil, err
	}

	if c.uploadTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.uploadTimeout)
		defer cancel()
	}

	target := c.apiBase + path
	req, err := c.NewRequest(ctx, http.MethodPost, target, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	req.ContentLength = length

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if err := c.checkResponse(req, resp, 1); err != nil {
		return nil, err
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &ConnectionError{Method: req.Method, URL: target, Err: err}
	}

	var job Job
	if err := decodeJSON(data, target, &job); err != nil {
		return nil, err
	}
	return &job, nil
}

func escapeQuotes(s string) string {
	return strings.NewReplacer("\\", "\\\\", `"`, "\\\"").Replace(s)
}
