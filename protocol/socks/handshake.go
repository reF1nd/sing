package socks

import (
	std_bufio "bufio"
	"context"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	"github.com/sagernet/sing/common/canceler"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/varbin"
	"github.com/sagernet/sing/protocol/socks/socks4"
	"github.com/sagernet/sing/protocol/socks/socks5"
)

type HandlerEx interface {
	N.TCPConnectionHandlerEx
	N.UDPConnectionHandlerEx
}

type PacketListener interface {
	ListenPacket(listenConfig net.ListenConfig, ctx context.Context, network string, address string) (net.PacketConn, error)
}

func ClientHandshake4(conn io.ReadWriter, command byte, destination M.Socksaddr, username string) (socks4.Response, error) {
	err := socks4.WriteRequest(conn, socks4.Request{
		Command:     command,
		Destination: destination,
		Username:    username,
	})
	if err != nil {
		return socks4.Response{}, err
	}
	response, err := socks4.ReadResponse(varbin.StubReader(conn))
	if err != nil {
		return socks4.Response{}, err
	}
	if response.ReplyCode != socks4.ReplyCodeGranted {
		err = E.New("socks4: request rejected, code= ", response.ReplyCode)
	}
	return response, err
}

func ClientHandshake5(conn io.ReadWriter, command byte, destination M.Socksaddr, username string, password string) (socks5.Response, error) {
	reader := varbin.StubReader(conn)
	var method byte
	if username == "" {
		method = socks5.AuthTypeNotRequired
	} else {
		method = socks5.AuthTypeUsernamePassword
	}
	err := socks5.WriteAuthRequest(conn, socks5.AuthRequest{
		Methods: []byte{method},
	})
	if err != nil {
		return socks5.Response{}, err
	}
	authResponse, err := socks5.ReadAuthResponse(reader)
	if err != nil {
		return socks5.Response{}, err
	}
	if authResponse.Method == socks5.AuthTypeUsernamePassword {
		err = socks5.WriteUsernamePasswordAuthRequest(conn, socks5.UsernamePasswordAuthRequest{
			Username: username,
			Password: password,
		})
		if err != nil {
			return socks5.Response{}, err
		}
		usernamePasswordResponse, err := socks5.ReadUsernamePasswordAuthResponse(reader)
		if err != nil {
			return socks5.Response{}, err
		}
		if usernamePasswordResponse.Status != socks5.UsernamePasswordStatusSuccess {
			return socks5.Response{}, E.New("socks5: incorrect user name or password")
		}
	} else if authResponse.Method != socks5.AuthTypeNotRequired {
		return socks5.Response{}, E.New("socks5: unsupported auth method: ", authResponse.Method)
	}

	if command == socks5.CommandUDPAssociate {
		if destination.Addr.IsPrivate() {
			if destination.Addr.Is6() {
				destination.Addr = netip.AddrFrom4([4]byte{127, 0, 0, 1})
			} else {
				destination.Addr = netip.IPv6Loopback()
			}
		} else if destination.Addr.IsGlobalUnicast() {
			if destination.Addr.Is6() {
				destination.Addr = netip.IPv6Unspecified()
			} else {
				destination.Addr = netip.IPv4Unspecified()
			}
		} else {
			destination.Addr = netip.IPv6Unspecified()
		}
		destination.Port = 0
	}

	err = socks5.WriteRequest(conn, socks5.Request{
		Command:     command,
		Destination: destination,
	})
	if err != nil {
		return socks5.Response{}, err
	}
	response, err := socks5.ReadResponse(reader)
	if err != nil {
		return socks5.Response{}, err
	}
	if response.ReplyCode != socks5.ReplyCodeSuccess {
		err = E.New("socks5: request rejected, code=", response.ReplyCode)
	}
	return response, err
}

func HandleConnectionEx(
	ctx context.Context, conn net.Conn, reader *std_bufio.Reader,
	authenticator *auth.Authenticator,
	handler HandlerEx,
	packetListener PacketListener,
	udpTimeout time.Duration,
	// resolver TorResolver,
	source M.Socksaddr,
	onClose N.CloseHandlerFunc,
) error {
	return handleConnectionEx(ctx, nil, conn, reader, authenticator, handler, packetListener, udpTimeout, source, onClose, false)
}

func ServeConnectionEx(
	ctx context.Context, shutdownCtx context.Context, conn net.Conn, reader *std_bufio.Reader,
	authenticator *auth.Authenticator,
	handler HandlerEx,
	packetListener PacketListener,
	udpTimeout time.Duration,
	// resolver TorResolver,
	source M.Socksaddr,
	onClose N.CloseHandlerFunc,
) error {
	return handleConnectionEx(ctx, shutdownCtx, conn, reader, authenticator, handler, packetListener, udpTimeout, source, onClose, true)
}

func handleConnectionEx(
	ctx context.Context, shutdownCtx context.Context, conn net.Conn, reader *std_bufio.Reader,
	authenticator *auth.Authenticator,
	handler HandlerEx,
	packetListener PacketListener,
	udpTimeout time.Duration,
	// resolver TorResolver,
	source M.Socksaddr,
	onClose N.CloseHandlerFunc,
	ownLifecycle bool,
) error {
	guard := newConnGuard(ctx, shutdownCtx, sync.OnceValue(conn.Close))
	finish := func(err error) error {
		if !ownLifecycle {
			guard.release()
			return err
		}
		alreadyClosed, canceled := guard.claimClose()
		if canceled {
			err = guard.cancelErr()
		}
		if alreadyClosed {
			if onClose != nil {
				onClose(err)
			}
			return err
		}
		return N.CloseOnHandshakeFailure(&onceCloseReporter{
			conn:      conn,
			closeOnce: guard.closeTCP,
		}, onClose, err)
	}
	if err := guard.checkCanceled(); err != nil {
		return finish(err)
	}
	version, err := reader.ReadByte()
	if err != nil {
		if guard.wasCanceled() {
			return finish(guard.cancelErr())
		}
		return finish(err)
	}
	switch version {
	case socks4.Version:
		var request socks4.Request
		request, err = socks4.ReadRequest0(reader)
		if err != nil {
			if guard.wasCanceled() {
				return finish(guard.cancelErr())
			}
			return finish(err)
		}
		switch request.Command {
		case socks4.CommandConnect:
			if authenticator != nil {
				if !authenticator.Verify(request.Username, "") {
					err = socks4.WriteResponse(conn, socks4.Response{
						ReplyCode: socks4.ReplyCodeRejectedOrFailed,
					})
					if err != nil {
						if guard.wasCanceled() {
							return finish(guard.cancelErr())
						}
						return finish(err)
					}
					return finish(E.New("socks4: authentication failed, username=", request.Username))
				}
				ctx = auth.ContextWithUser(ctx, request.Username)
			}
			if err = guard.handoff(); err != nil {
				return finish(err)
			}
			handler.NewConnectionEx(ctx, cachedConn(NewLazyConn(conn, version), reader), source, request.Destination, onClose)
			return nil
		/*case CommandTorResolve, CommandTorResolvePTR:
		if resolver == nil {
			return E.New("socks4: torsocks: commands not implemented")
		}
		return handleTorSocks4(ctx, conn, request, resolver)*/
		default:
			err = socks4.WriteResponse(conn, socks4.Response{
				ReplyCode: socks4.ReplyCodeRejectedOrFailed,
			})
			if err != nil {
				if guard.wasCanceled() {
					return finish(guard.cancelErr())
				}
				return finish(err)
			}
			return finish(E.New("socks4: unsupported command ", request.Command))
		}
	case socks5.Version:
		var authRequest socks5.AuthRequest
		authRequest, err = socks5.ReadAuthRequest0(reader)
		if err != nil {
			if guard.wasCanceled() {
				return finish(guard.cancelErr())
			}
			return finish(err)
		}
		var authMethod byte
		if authenticator != nil && !common.Contains(authRequest.Methods, socks5.AuthTypeUsernamePassword) {
			err = socks5.WriteAuthResponse(conn, socks5.AuthResponse{
				Method: socks5.AuthTypeNoAcceptedMethods,
			})
			if err != nil {
				if guard.wasCanceled() {
					return finish(guard.cancelErr())
				}
				return finish(err)
			}
			return finish(E.New("socks5: no acceptable auth methods"))
		}
		if authenticator != nil {
			authMethod = socks5.AuthTypeUsernamePassword
		} else {
			authMethod = socks5.AuthTypeNotRequired
		}
		err = socks5.WriteAuthResponse(conn, socks5.AuthResponse{
			Method: authMethod,
		})
		if err != nil {
			if guard.wasCanceled() {
				return finish(guard.cancelErr())
			}
			return finish(err)
		}
		if authMethod == socks5.AuthTypeUsernamePassword {
			var usernamePasswordAuthRequest socks5.UsernamePasswordAuthRequest
			usernamePasswordAuthRequest, err = socks5.ReadUsernamePasswordAuthRequest(reader)
			if err != nil {
				if guard.wasCanceled() {
					return finish(guard.cancelErr())
				}
				return finish(err)
			}
			ctx = auth.ContextWithUser(ctx, usernamePasswordAuthRequest.Username)
			response := socks5.UsernamePasswordAuthResponse{}
			if authenticator.Verify(usernamePasswordAuthRequest.Username, usernamePasswordAuthRequest.Password) {
				response.Status = socks5.UsernamePasswordStatusSuccess
			} else {
				response.Status = socks5.UsernamePasswordStatusFailure
			}
			err = socks5.WriteUsernamePasswordAuthResponse(conn, response)
			if err != nil {
				if guard.wasCanceled() {
					return finish(guard.cancelErr())
				}
				return finish(err)
			}
			if response.Status != socks5.UsernamePasswordStatusSuccess {
				return finish(E.New("socks5: authentication failed, username=", usernamePasswordAuthRequest.Username, ", password=", usernamePasswordAuthRequest.Password))
			}
		}
		var request socks5.Request
		request, err = socks5.ReadRequest(reader)
		if err != nil {
			if guard.wasCanceled() {
				return finish(guard.cancelErr())
			}
			return finish(err)
		}
		switch request.Command {
		case socks5.CommandConnect:
			if err = guard.handoff(); err != nil {
				return finish(err)
			}
			handler.NewConnectionEx(ctx, cachedConn(NewLazyConn(conn, version), reader), source, request.Destination, onClose)
			return nil
		case socks5.CommandUDPAssociate:
			if err = guard.checkCanceled(); err != nil {
				return finish(err)
			}
			var (
				listenConfig net.ListenConfig
				udpConn      net.PacketConn
			)
			if packetListener != nil {
				udpConn, err = packetListener.ListenPacket(listenConfig, ctx, M.NetworkFromNetAddr("udp", M.AddrFromNet(conn.LocalAddr())), M.SocksaddrFrom(M.AddrFromNet(conn.LocalAddr()), 0).String())
			} else {
				udpConn, err = listenConfig.ListenPacket(ctx, M.NetworkFromNetAddr("udp", M.AddrFromNet(conn.LocalAddr())), M.SocksaddrFrom(M.AddrFromNet(conn.LocalAddr()), 0).String())
			}
			if err != nil {
				return finish(E.Cause(err, "socks5: listen udp"))
			}
			closeUDP := sync.OnceValue(udpConn.Close)
			if !guard.addCloseFn(closeUDP) {
				return finish(guard.cancelErr())
			}
			err = socks5.WriteResponse(conn, socks5.Response{
				ReplyCode: socks5.ReplyCodeSuccess,
				Bind:      M.SocksaddrFromNet(udpConn.LocalAddr()).Unwrap(),
			})
			if err != nil {
				_ = closeUDP()
				if guard.wasCanceled() {
					return finish(guard.cancelErr())
				}
				return finish(E.Cause(err, "socks5: write response"))
			}
			serverConn := bufio.NewServerPacketConn(udpConn)
			closePair := sync.OnceValue(func() error {
				return E.Errors(closeUDP(), guard.closeTCP())
			})
			associateConn := newAssociatePacketConn(serverConn, M.Socksaddr{}, conn, closePair)
			tcpMonitorDone := make(chan struct{})
			go func() {
				defer close(tcpMonitorDone)
				var buffer [1]byte
				_, _ = conn.Read(buffer[:])
				_ = associateConn.Close()
			}()
			var socksPacketConn N.PacketConn = associateConn
			if udpTimeout > 0 {
				udpConn.SetReadDeadline(time.Now().Add(udpTimeout))
			}
			var firstPacket *buf.Buffer
			var destination M.Socksaddr
			readWaiter, hasReadWaiter := bufio.CreatePacketReadWaiter(socksPacketConn)
			if hasReadWaiter {
				readWaiter.InitializeReadWaiter(N.ReadWaitOptions{})
				firstPacket, destination, err = readWaiter.WaitReadPacket()
			} else {
				firstPacket = buf.NewPacket()
				destination, err = socksPacketConn.ReadPacket(firstPacket)
			}
			if err != nil {
				firstPacket.Release()
				guard.closeAll()
				<-tcpMonitorDone
				if guard.wasCanceled() {
					return finish(guard.cancelErr())
				}
				return finish(E.Cause(err, "socks5: read first packet"))
			}
			if udpTimeout > 0 {
				udpConn.SetReadDeadline(time.Time{})
			}
			if err = guard.handoff(); err != nil {
				firstPacket.Release()
				guard.closeAll()
				<-tcpMonitorDone
				return finish(err)
			}
			if udpTimeout > 0 {
				ctx, socksPacketConn = canceler.NewPacketConn(ctx, socksPacketConn, udpTimeout)
			}
			socksPacketConn = bufio.NewCachedPacketConn(socksPacketConn, firstPacket, destination)
			handler.NewPacketConnectionEx(ctx, socksPacketConn, M.SocksaddrFromNet(serverConn.RemoteAddr()).Unwrap(), destination, onClose)
			return nil
		/*case CommandTorResolve, CommandTorResolvePTR:
		if resolver == nil {
			return E.New("socks4: torsocks: commands not implemented")
		}
		return handleTorSocks5(ctx, conn, request, resolver)*/
		default:
			err = socks5.WriteResponse(conn, socks5.Response{
				ReplyCode: socks5.ReplyCodeUnsupported,
			})
			if err != nil {
				if guard.wasCanceled() {
					return finish(guard.cancelErr())
				}
				return finish(err)
			}
			return finish(E.New("socks5: unsupported command ", request.Command))
		}
	}
	return finish(os.ErrInvalid)
}

func cachedConn(conn net.Conn, reader *std_bufio.Reader) net.Conn {
	if reader.Buffered() == 0 {
		return conn
	}
	buffer := buf.NewSize(reader.Buffered())
	common.Must1(buffer.ReadFullFrom(reader, buffer.FreeLen()))
	return bufio.NewCachedConn(conn, buffer)
}
