package utils

import (
	"errors"
	"fmt"
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

func InitProcess() {
}

func SetSocketReuse(fd uintptr) {
	SetSockoptInt(fd, syscall.SOL_SOCKET, unix.SO_REUSEPORT, 1)
}

// SetDSCP 修改已经创建的upd链接的tos
func SetDSCP(conn *net.UDPConn, dscp int) error {
	if conn == nil {
		return fmt.Errorf("无效的连接udp连接")
	}
	rawConn, err := conn.SyscallConn()
	if err != nil {
		return fmt.Errorf("获取原始连接发生错误: %w", err)
	}
	var errs []error
	err = rawConn.Control(func(fd uintptr) {
		e := SetSocketDSCP(fd, dscp)
		if e != nil {
			errs = append(errs, e)
		}
	})
	if err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return fmt.Errorf("设置DSCP失败: %v", errs)
	}
	return nil
}

func SetSocketDSCP(fd uintptr, dscp int) error {
	tos := dscp << 2
	var errs []error
	if e := SetSockoptInt(fd, syscall.IPPROTO_IP, syscall.IP_TOS, tos); e != nil {
		errs = append(errs, fmt.Errorf("警告: 设置 IPv4 DSCP 失败 (可能需要管理员权限或系统支持): %w", e))
	}
	_ = SetSockoptInt(fd, syscall.IPPROTO_IPV6, syscall.IPV6_TCLASS, tos)
	////0x1d, // IPV6_TCLASS = 29 on Linux, but better use constant
	//if e := SetSockoptInt(fd, syscall.IPPROTO_IPV6, syscall.IPV6_TCLASS, tos); e != nil {
	//	errs = append(errs, fmt.Errorf("警告: 设置 IPv6 DSCP 失败 (可能需要管理员权限或系统支持): %w", e))
	//}
	return errors.Join(errs...)
}

func GetSockoptInt(fd uintptr, level, opt int) (int, error) {
	return syscall.GetsockoptInt(int(fd), level, opt)
}

func SetSockoptInt(fd uintptr, level, opt int, value int) (err error) {
	return syscall.SetsockoptInt(int(fd), level, opt, value)
}

func SetSockoptMin(fd uintptr, level, opt int, value int) (err error) {
	newValue := 0
	curSize, _ := syscall.GetsockoptInt(int(fd), level, opt)
	if curSize > 0 {
		if curSize < value {
			newValue = value
		}
	} else {
		newValue = value
	}
	if newValue > 0 {
		return syscall.SetsockoptInt(int(fd), level, opt, value)
	}
	return nil
}
