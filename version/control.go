package version

import (
	"log/slog"
	"net/http"
	"os"
	"path/filepath"

	"github.com/DeleteElf/zero-net/framework/network"
)

func UpdateVersion(version, savePath string, callback func()) {

}

func Download(url, filename string) bool {
	data, err := network.HttpRequest(url, http.MethodGet, "", nil)
	if err != nil {
		slog.Error("文件下载失败", slog.String(url, err.Error()))
		return false
	}
	dir := filepath.Dir(filename) // 从路径提取目录部分
	if err := os.MkdirAll(dir, 0755); err != nil {
		slog.Error("创建目录失败", slog.String(filename, err.Error()))
		return false
	}
	f, err := os.Create(filename)
	if err != nil {
		slog.Error("打开文件失败", slog.String(filename, err.Error()))
		return false
	}
	defer func(f *os.File) {
		_ = f.Close()
	}(f)
	wrote, err := f.Write(data)
	if err != nil {
		slog.Error("写入文件发生错误", slog.String(filename, err.Error()))
		return false
	}
	if wrote == 0 {
		return false
	}
	return true
}
