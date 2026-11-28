package gost

import (
	"io"
	"net"
	"time"

	"fmt"
	"github.com/go-log/log"
)

// Accepter represents a network endpoint that can accept connection from peer.
type Accepter interface {
	Accept() (net.Conn, error)
}

// Server is a proxy server.
type Server struct {
	Listener Listener
	Handler  Handler
	options  *ServerOptions
}

// Init intializes server with given options.
func (s *Server) Init(opts ...ServerOption) {
	if s.options == nil {
		s.options = &ServerOptions{}
	}
	for _, opt := range opts {
		opt(s.options)
	}
}

// Addr returns the address of the server
func (s *Server) Addr() net.Addr {
	return s.Listener.Addr()
}

// Close closes the server
func (s *Server) Close() error {
	return s.Listener.Close()
}

// Serve serves as a proxy server.
func (s *Server) Serve(h Handler, opts ...ServerOption) error {
	s.Init(opts...)

	if s.Listener == nil {
		ln, err := TCPListener("")
		if err != nil {
			return err
		}
		s.Listener = ln
	}

	if h == nil {
		h = s.Handler
	}
	if h == nil {
		h = HTTPHandler()
	}

	l := s.Listener
	var tempDelay time.Duration
	for {
		conn, e := l.Accept()
		if e != nil {
			if ne, ok := e.(net.Error); ok && ne.Temporary() {
				if tempDelay == 0 {
					tempDelay = 5 * time.Millisecond
				} else {
					tempDelay *= 2
				}
				if max := 1 * time.Second; tempDelay > max {
					tempDelay = max
				}
				log.Logf("server: Accept error: %v; retrying in %v", e, tempDelay)
				time.Sleep(tempDelay)
				continue
			}
			return e
		}
		tempDelay = 0

		go h.Handle(conn)
	}
}

// Run starts to serve.
func (s *Server) Run() error {
	return s.Serve(s.Handler)
}

// ServerOptions holds the options for Server.
type ServerOptions struct {
}

// ServerOption allows a common way to set server options.
type ServerOption func(opts *ServerOptions)

// Listener is a proxy server listener, just like a net.Listener.
type Listener interface {
	net.Listener
}

func transport(rw1, rw2 io.ReadWriter) error {
	rw1 = newIdleRW(rw1)
	rw2 = newIdleRW(rw2)

	errc := make(chan error, 2)
	go func() {
		errc <- copyBuffer(rw1, rw2)
	}()
	go func() {
		errc <- copyBuffer(rw2, rw1)
	}()

	// 用于强制解除另一方向阻塞的兜底关闭
	forceClose := func() {
		if c, ok := rw1.(io.Closer); ok {
			err := c.Close()
			if Debug {
				log.Logf("force close rw1: %T err=%v", rw1, err)
			}
		}
		if c, ok := rw2.(io.Closer); ok {
			err := c.Close()
			if Debug {
				log.Logf("force close rw2: %T err=%v", rw2, err)
			}
		}
	}

	var err2 error
	err1 := <-errc

	timer := time.NewTimer(CloseTimeout)
	defer timer.Stop()

	select {
	case err2 = <-errc:
		if Debug {
			log.Logf("dualStream: both directions finished within grace period")
		}
		//forceClose()
	case <-timer.C:
		if Debug {
			log.Logf("dualStream: grace period timeout, force closing to unblock the other side")
		}
		forceClose()
		err2 = <-errc
	}

	if err1 != nil && err1 != io.EOF {
		return err1
	}
	if err2 != nil && err2 != io.EOF {
		return err2
	}
	return nil
}

func copyBuffer(dst io.Writer, src io.Reader) error {
	buf := lPool.Get().([]byte)
	defer lPool.Put(buf)

	_, err := io.CopyBuffer(dst, src, buf)

	if cw, ok := dst.(closeWriter); ok {
		err := cw.CloseWrite()
		if Debug {
			if err != nil {
				log.Logf("CloseWrite failed: err=%v type=%T", err, dst)
			} else {
				log.Logf("CloseWrite success: type=%T", dst)
			}
		}
	} else if Debug {
		log.Logf("unsupported closeWriter: type=%T", dst)
	}
	return err
}

// 用作断言集合是否包含此能力
type closeWriter interface {
	CloseWrite() error
}

type deadlineRW interface {
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
}

type idleRWCloseWriter struct {
	*idleRW
	cw closeWriter
}

func (i *idleRWCloseWriter) CloseWrite() error {
	return i.cw.CloseWrite()
}

type idleRW struct {
	dl                deadlineRW
	rw                io.ReadWriter
	closer            io.Closer
	lastReadDeadline  time.Time
	lastWriteDeadline time.Time
}

func newIdleRW(rw io.ReadWriter) io.ReadWriter {
	dl, ok := rw.(deadlineRW)
	if Debug {
		if ok {
			log.Logf("supported deadlineRW: type=%T", rw)
		} else {
			log.Logf("unsupported deadlineRW: type=%T", rw)
		}
	}
	//if h, ok := rw.(*http2ReadWriter); ok {
	//	if c, ok := h.Reader.(io.Closer); ok {
	//		log.Logf("supported body close: type=%T", rw)
	//		cl = c
	//	}
	//}
	cl, ok := rw.(io.Closer)
	if Debug {
		if ok {
			log.Logf("supported close: type=%T", rw)
		} else {
			log.Logf("unsupported close: type=%T", rw)
		}
	}
	base := &idleRW{
		rw:     rw,
		dl:     dl,
		closer: cl,
	}

	// 只有当底层确实支持 CloseWrite 时，才包上一层 idleRWCloseWriter
	if cw, ok := rw.(closeWriter); ok {
		if Debug {
			log.Logf("supported closeWriter: type=%T", rw)
		}
		return &idleRWCloseWriter{idleRW: base, cw: cw}
	} else if Debug {
		log.Logf("unsupported closeWriter: type=%T", rw)
	}

	// 否则直接返回基础版。这样外部对它的 dst.(closeWriter) 断言就会安全地返回 false
	return base
}

func (i *idleRW) Read(p []byte) (int, error) {
	if i.dl != nil && IdleTimeout > 0 {
		now := time.Now()
		if now.Sub(i.lastReadDeadline) > RefreshInterval {
			i.lastReadDeadline = now
			//err := i.dl.SetReadDeadline(now.Add(IdleTimeout))
			var err error
			expiry := now.Add(IdleTimeout)
			err = i.dl.SetReadDeadline(expiry)
			errWrite := i.dl.SetWriteDeadline(expiry)
			if err == nil && errWrite != nil {
				err = errWrite
			}
			if Debug {
				if err != nil {
					log.Logf("SetReadDeadline failed: err=%v type=%T rw=%T", err, i.rw, i.dl)
				} else {
					log.Logf("SetReadDeadline success: type=%T rw=%T", i.rw, i.dl)
				}
			}
		}
	}
	return i.rw.Read(p)
}

func (i *idleRW) Write(p []byte) (int, error) {
	if i.dl != nil && IdleTimeout > 0 {
		now := time.Now()
		if now.Sub(i.lastWriteDeadline) > RefreshInterval {
			i.lastWriteDeadline = now
			//err := i.dl.SetWriteDeadline(now.Add(IdleTimeout))
			var err error
			expiry := now.Add(IdleTimeout)
			err = i.dl.SetWriteDeadline(expiry)
			errRead := i.dl.SetReadDeadline(expiry)
			if err == nil && errRead != nil {
				err = errRead
			}
			if Debug {
				if err != nil {
					log.Logf("SetWriteDeadline failed: err=%v type=%T rw=%T", err, i.rw, i.dl)
				} else {
					log.Logf("SetWriteDeadline success: type=%T rw=%T", i.rw, i.dl)
				}
			}
		}
	}
	return i.rw.Write(p)
}

func (i *idleRW) Close() error {
	if i.closer != nil {
		return i.closer.Close()
	} else {
		return fmt.Errorf("%T does not support Close", i.rw)
	}
}
