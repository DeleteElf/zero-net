package tests

import (
	"log/slog"
	"testing"

	"github.com/DeleteElf/zero-net/version"
)

func TestDownload(t *testing.T) {
	version.Download("https://192.168.199.159:3005/update/server_windows/1.0.26.112401/files/CGTeamworkRH/scripts/install-service.bat",
		"D:\\workspace\\c\\CgTeamworkRH\\build\\temp\\1.0.26.112401\\scripts\\update-service.bat")
}

func TestVersionUpdate(t *testing.T) {
	version.UpdateVersion("https://192.168.199.159:3005/api/update?product=client_windows&from=1.0.26.111301&to=&device_id=0A76DE8C-1AB1-35C3-A137-FC9E10B1EF9F",
		"D:\\workspace\\c\\CgTeamworkRH\\build\\temp\\1.0.26.112401", func(message string) {
			slog.Info("执行完成", slog.Any("执行结果", message))
		})
}

func TestVersionUpdateFailed(t *testing.T) {
	version.UpdateVersion("https://192.168.199.159:3005/api/update?product=client_windows&from=1.0.26.122301&to=1.0.26.112401&device_id=0A76DE8C-1AB1-35C3-A137-FC9E10B1EF9F",
		"D:\\workspace\\c\\CgTeamworkRH\\build\\temp\\1.0.26.112401", func(message string) {
			slog.Info("执行完成", slog.Any("执行结果", message))
		})
}
