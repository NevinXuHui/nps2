package accesslog

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"

	"github.com/felixge/httpsnoop"
)

type contextKey struct{}

func FromContext(ctx context.Context) *Session { s, _ := ctx.Value(contextKey{}).(*Session); return s }

// HTTP records one request rather than one keep-alive connection. Protocol
// upgrades last until the handler returns; hijacked byte counts are recorded
// by the relay, separately from ordinary response body counts.
func HTTP(w http.ResponseWriter, r *http.Request, meta Record) (http.ResponseWriter, *http.Request, func()) {
	if Default() == nil {
		return w, r, func() {}
	}
	meta.Kind = "http"
	meta.Protocol = r.Proto
	meta.Source = r.RemoteAddr
	meta.Method = r.Method
	meta.Domain = r.Host
	meta.Path = r.URL.EscapedPath()
	meta.VisitorOS, meta.VisitorBrowser = visitorAgent(r.UserAgent())
	a := Start(meta)
	if r.Body != nil {
		r.Body = &bodyReader{ReadCloser: r.Body, session: a}
	}
	ctx := context.WithValue(r.Context(), contextKey{}, a)
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		c := info.Conn
		for range 4 {
			if t, ok := c.(*TargetConn); ok {
				a.Update(func(r *Record) { r.Target = t.Target })
				break
			}
			if n, ok := c.(interface{ NetConn() net.Conn }); ok {
				c = n.NetConn()
			} else {
				break
			}
		}
	}})
	r = r.WithContext(ctx)
	w = httpsnoop.Wrap(w, httpsnoop.Hooks{
		WriteHeader: func(next httpsnoop.WriteHeaderFunc) httpsnoop.WriteHeaderFunc {
			return func(code int) {
				a.Update(func(r *Record) {
					if r.StatusCode == 0 && (code >= 200 || code == 101) {
						r.StatusCode = code
					}
				})
				next(code)
			}
		},
		Write: func(next httpsnoop.WriteFunc) httpsnoop.WriteFunc {
			return func(b []byte) (int, error) {
				a.Update(func(r *Record) {
					if r.StatusCode == 0 {
						r.StatusCode = 200
					}
				})
				n, err := next(b)
				a.Add(0, int64(n))
				a.SetError(err)
				return n, err
			}
		},
		Flush: func(next httpsnoop.FlushFunc) httpsnoop.FlushFunc {
			return func() {
				a.Update(func(r *Record) {
					if r.StatusCode == 0 {
						r.StatusCode = 200
					}
				})
				next()
			}
		},
		Hijack: func(next httpsnoop.HijackFunc) httpsnoop.HijackFunc {
			return func() (net.Conn, *bufio.ReadWriter, error) { c, rw, err := next(); a.SetError(err); return c, rw, err }
		},
	})
	return w, r, func() {
		if r.Context().Err() != nil {
			a.SetError(r.Context().Err())
		}
		a.Update(func(r *Record) {
			if r.StatusCode == 0 && r.Error == "" {
				r.StatusCode = 200
			}
		})
		a.Finish(nil)
	}
}

type bodyReader struct {
	io.ReadCloser
	session *Session
}

func (b *bodyReader) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.session.Add(int64(n), 0)
	if err != nil && !errors.Is(err, io.EOF) {
		b.session.SetError(err)
	}
	return n, err
}

// TargetConn preserves the actual selected backend even when a pooled upstream
// connection is reused for a subsequent HTTP request.
type TargetConn struct {
	net.Conn
	Target string
}

type CountConn struct {
	net.Conn
	Session *Session
}

func (c *CountConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.Session.Add(int64(n), 0)
	c.Session.NoteIOError(err)
	return n, err
}
func (c *CountConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.Session.Add(0, int64(n))
	c.Session.NoteIOError(err)
	return n, err
}
func (c *CountConn) CloseWrite() error {
	if c, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return c.CloseWrite()
	}
	return nil
}
func (c *CountConn) CloseRead() error {
	if c, ok := c.Conn.(interface{ CloseRead() error }); ok {
		return c.CloseRead()
	}
	return nil
}
func (a *Session) NoteIOError(err error) {
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && !errors.Is(err, io.ErrClosedPipe) {
		a.SetError(err)
	}
}

// ObserveRelayError also receives backend I/O and traffic/time limit failures.
func (c *CountConn) ObserveRelayError(err error) { c.Session.NoteIOError(err) }
