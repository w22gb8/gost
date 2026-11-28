package gost

import (
	"fmt"
	"github.com/go-log/log"
	"golang.org/x/sys/unix"
	"net"
	"syscall"
	"time"
)

// tcpTransporter is a raw TCP transporter.
type tcpTransporter struct{}

// TCPTransporter creates a raw TCP client.
func TCPTransporter() Transporter {
	return &tcpTransporter{}
}

// 当有-F时连接第一个-F使用此Dial，否则使用chain.go内Dial
func (tr *tcpTransporter) Dial(addr string, options ...DialOption) (net.Conn, error) {
	opts := &DialOptions{}
	for _, option := range options {
		option(opts)
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DialTimeout
	}
	if opts.Chain == nil {
		Mark := opts.Mark
		Interface := opts.Interface
		LocalAddr := opts.LocalAddr
		KeepAlive := opts.KeepAlive

		if Debug {
			log.Logf("tcp dial options=%v", opts)
			log.Logf("tcp dial mark=%d", Mark)
			log.Logf("tcp dial localaddr=%s", LocalAddr)
			log.Logf("tcp dial interface=%s", Interface)
			log.Logf("tcp dial keepalive=%v", KeepAlive)
		}

		d, err := NewCustomDialer(Mark, timeout, Interface, LocalAddr)
		if err != nil {
			log.Logf("tcp init dialer failed: %v", err)
			return nil, fmt.Errorf("tcp init dialer failed: %v", err)
		}

		conn, err := d.Dial("tcp", addr)
		//conn, err = net.DialTimeout("tcp", addr, timeout)
		if err != nil && KeepAlive {
			tuneTCP(conn)
		}
		return conn, err

	}
	if Debug {
		log.Logf("tcp dial with chain %s", addr)
	}
	return opts.Chain.Dial(addr)
}

func (tr *tcpTransporter) Handshake(conn net.Conn, options ...HandshakeOption) (net.Conn, error) {
	return conn, nil
}

func (tr *tcpTransporter) Multiplex() bool {
	return false
}

// 动态传递keepalive参数到TCPListener
// 1. 定义选项结构体
type ListenerOptions struct {
	KeepAlive bool
}

// 2. 定义 Option 函数类型
type ListenerOption func(*ListenerOptions)

// 3. 编写设置该参数的具体 Option 函数
func KeepAliveListenerOption(d bool) ListenerOption {
	return func(opts *ListenerOptions) {
		opts.KeepAlive = d
	}
}

// 当开启keepalive时使用此listener
type customKeepAliveListener struct {
	net.Listener
	keepAlive bool
}

func (l *customKeepAliveListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	tuneTCP(conn)
	return conn, nil
}

type tcpListener struct {
	net.Listener
}

// TCPListener creates a Listener for TCP proxy server.
func TCPListener(addr string, opts ...ListenerOption) (Listener, error) {
	options := &ListenerOptions{}
	for _, opt := range opts {
		opt(options)
	}

	laddr, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return nil, err
	}
	ln, err := net.ListenTCP("tcp", laddr)
	if err != nil {
		return nil, err
	}

	if options.KeepAlive {
		return &customKeepAliveListener{Listener: ln, keepAlive: options.KeepAlive}, nil
	} else {
		return &tcpListener{Listener: tcpKeepAliveListener{ln}}, nil
	}
}

type tcpKeepAliveListener struct {
	*net.TCPListener
}

func (ln tcpKeepAliveListener) Accept() (c net.Conn, err error) {
	tc, err := ln.AcceptTCP()
	if err != nil {
		return
	}
	//tc.SetKeepAlive(true)
	//tc.SetKeepAlivePeriod(KeepAliveTime)
	return tc, nil
}

func tuneTCP(conn net.Conn) {
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		log.Logf("tuneTCP skipped: conn is not *net.TCPConn (type: %T)", conn)
		return
	}

	if Debug {
		log.Logf("tuneTCP local: %s -> remote: %s", tcpConn.LocalAddr(), tcpConn.RemoteAddr())
	}

	// 新版golang有原生函数
	//tcpConn.SetKeepAliveConfig(net.KeepAliveConfig{
	//	Enable:   true,
	//	Idle:     60 * time.Second,
	//	Interval: 30 * time.Second,
	//	Count:    6,
	//})

	// 开启 TCP KeepAlive
	//if err := tcpConn.SetKeepAlive(true); err != nil {
	//	log.Printf("SetKeepAlive failed: %v", err)
	//}

	// 禁用 Nagle 算法 (NoDelay)
	//if err := tcpConn.SetNoDelay(true); err != nil {
	//	log.Printf("SetNoDelay failed: %v", err)
	//}

	// 获取底层文件描述符 (FD)
	rawConn, err := tcpConn.SyscallConn()
	if err != nil {
		log.Logf("SyscallConn failed: %v", err)
		return
	}
	userTimeout := (KeepIdle + (KeepIntvl * KeepCnt)) * 1000

	err = rawConn.Control(func(fd uintptr) {
		intFd := int(fd)

		opts := []struct {
			name  string
			level int
			opt   int
			val   int
		}{
			{"SO_KEEPALIVE", unix.SOL_SOCKET, unix.SO_KEEPALIVE, 1},                    // 启用keepalive
			{"TCP_KEEPIDLE", unix.IPPROTO_TCP, unix.TCP_KEEPIDLE, KeepIdle},            // 60秒后开始探测
			{"TCP_KEEPINTVL", unix.IPPROTO_TCP, unix.TCP_KEEPINTVL, KeepIntvl},         // 探测间隔 30秒
			{"TCP_KEEPCNT", unix.IPPROTO_TCP, unix.TCP_KEEPCNT, KeepCnt},               // 重试 6 次
			{"TCP_USER_TIMEOUT", unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, userTimeout}, // 写入数据后等待ack时间 240000毫秒 = 240秒
			{"TCP_NODELAY", unix.IPPROTO_TCP, unix.TCP_NODELAY, 1},
		}

		for _, o := range opts {
			if err := unix.SetsockoptInt(intFd, o.level, o.opt, o.val); err != nil {
				log.Logf("Setsockoption %s=%d err, local: %s -> remote: %s %v", o.name, o.val, tcpConn.LocalAddr(), tcpConn.RemoteAddr(), err)
			} else if Debug {
				log.Logf("Setsockoption %s=%d sus, local: %s -> remote: %s", o.name, o.val, tcpConn.LocalAddr(), tcpConn.RemoteAddr())
			}
		}
	})
	if err != nil {
		log.Logf("Control failed: %v", err)
	}
}

func NewCustomDialer(mark int, timeout time.Duration, interfaceName string, localAddr string) (*net.Dialer, error) {
	d := &net.Dialer{
		Timeout: timeout,
	}

	if localAddr != "" {
		ip := net.ParseIP(localAddr)
		if ip != nil {
			d.LocalAddr = &net.TCPAddr{IP: ip, Port: 0}
		} else {
			addr, err := net.ResolveTCPAddr("tcp", localAddr)
			if err == nil {
				d.LocalAddr = addr
			}
		}
		if d.LocalAddr == nil {
			log.Logf("net dialer parse local addr %s failed", localAddr)
			return nil, fmt.Errorf("net dialer parse local addr [%s] failed", localAddr)
		} else if Debug {
			log.Logf("net dialer set local addr %s success", localAddr)
		}
	}

	if mark > 0 || interfaceName != "" {
		d.Control = func(network, address string, cc syscall.RawConn) error {
			var innerErr error

			err := cc.Control(func(fd uintptr) {
				if mark > 0 {
					err := unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_MARK, mark)
					if err != nil {
						innerErr = fmt.Errorf("set mark %d error: %v", mark, err)
						log.Logf("net dialer set mark %d error: %v", mark, err)
						return
					} else if Debug {
						log.Logf("net dialer set mark %d success", mark)
					}
				}

				if interfaceName != "" {
					err := unix.BindToDevice(int(fd), interfaceName)
					if err != nil {
						innerErr = fmt.Errorf("set interface %s error: %v", interfaceName, err)
						log.Logf("net dialer set interface %s error: %v", interfaceName, err)
						return
					} else if Debug {
						log.Logf("net dialer set interface %d success", interfaceName)
					}
				}
			})

			if err != nil {
				log.Logf("cc.Control failed: %v", err)
				return fmt.Errorf("cc.Control failed: %v", err)
			}

			if innerErr != nil {
				return innerErr
			}

			return nil
		}
	}
	return d, nil
}
