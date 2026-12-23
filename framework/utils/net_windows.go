package utils

/*
#cgo windows LDFLAGS: -lWinmm

#include <windows.h>

int SetTimePeriod() {
    if (timeBeginPeriod(1) == TIMERR_NOERROR) {
        return 0;
    }
    return -1;
}
*/
import "C"

import (
	"fmt"
	"log/slog"
	"net"
	"syscall"
)

func InitProcess() {
	if C.SetTimePeriod() != 0 {
		slog.Info("SetTimePeriod fail")
	} else {
		slog.Info("SetTimePeriod")
	}
}

func SetSocketReuse(fd uintptr) {
	SetSockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
}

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
	var err error
	if e := SetSockoptInt(fd, syscall.IPPROTO_IP, syscall.IP_TOS, tos); e != nil {
		err = fmt.Errorf("警告: 设置 IPv4 DSCP 失败 (可能需要管理员权限或系统支持): %w", e)
	}
	return err
}

func GetSockoptInt(fd uintptr, level, opt int) (int, error) {
	return syscall.GetsockoptInt(syscall.Handle(fd), level, opt)
}

func SetSockoptInt(fd uintptr, level, opt int, value int) (err error) {
	return syscall.SetsockoptInt(syscall.Handle(fd), level, opt, value)
}

func SetSockoptMin(fd uintptr, level, opt int, value int) (err error) {
	return syscall.SetsockoptInt(syscall.Handle(fd), level, opt, value)
}
