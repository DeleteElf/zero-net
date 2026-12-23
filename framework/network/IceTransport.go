package network

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"syscall"

	"github.com/DeleteElf/zero-net/framework/utils"
	"github.com/pion/transport/v4"
	"github.com/pion/transport/v4/stdnet"
)

type IceTransport struct {
	Tos int
	transport.ListenConfig
	stdnet.Net
}

func NewIceTransport(tos int) *IceTransport {
	result := &IceTransport{Tos: tos}
	result.ListenConfig = result.CreateListenConfig(&net.ListenConfig{})
	err := result.UpdateInterfaces() //必须更新接口才能得到所有的候选地址
	if err != nil {
		return nil
	}
	return result
}

func (t *IceTransport) CreateDialer(d *net.Dialer) transport.Dialer {
	slog.Warn("创建 Dialer ！")
	if d == nil {
		d = &net.Dialer{}
	}
	origControl := d.Control
	d.Control = func(network, address string, c syscall.RawConn) error {
		if origControl != nil {
			if err := origControl(network, address, c); err != nil {
				return err
			}
		}
		return c.Control(func(fd uintptr) {
			if err := utils.SetSocketDSCP(fd, t.Tos); err != nil {
				slog.Warn("设置 DSCP 失败", slog.Any("err", err))
			}
		})
	}

	return t.Net.CreateDialer(d)
}

func (t *IceTransport) CreateListenConfig(d *net.ListenConfig) transport.ListenConfig {
	slog.Warn("创建 ListenConfig ！")
	d.Control = func(network, address string, c syscall.RawConn) error {
		return c.Control(func(fd uintptr) {
			err := utils.SetSocketDSCP(fd, t.Tos)
			if err != nil {
				slog.Warn("设置dscp的tos时，发生错误", slog.Any("err", err))
			} else {
				slog.Info("创建Qos成功", slog.Any("qos", t.Tos))
			}
		})
	}
	return t.Net.CreateListenConfig(d)
}

// ListenPacket 创建 UDP socket（pion/ice 主要用这个）
func (t *IceTransport) ListenPacket(network, address string) (net.PacketConn, error) {
	slog.Warn("通过 ListenPacket 创建！")
	return t.ListenConfig.ListenPacket(context.Background(), network, address)
}

// ListenUDP 同样需要拦截
func (t *IceTransport) ListenUDP(network string, laddr *net.UDPAddr) (transport.UDPConn, error) {
	slog.Warn("通过 ListenUDP 创建！！")
	//return t.ListenConfig.ListenUDP(network, laddr)
	address := ""
	if laddr != nil {
		address = laddr.String()
	}
	pc, err := t.ListenConfig.ListenPacket(context.Background(), network, address)
	if err != nil {
		return nil, err
	}
	udpConn, ok := pc.(*net.UDPConn)
	if !ok {
		_ = pc.Close()
		return nil, fmt.Errorf("非 UDPConn: %T", pc)
	}
	return udpConn, nil
}
