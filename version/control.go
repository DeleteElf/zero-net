package version

import (
	"crypto/tls"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/DeleteElf/zero-net/framework/utils"
)

func callbackResult(result *utils.JsonObject, callback func(message string)) {
	jsonString, err := utils.ToJsonString(result)
	if err != nil {
		return
	}
	callback(jsonString)
}

func GetHttpClient() *http.Client {
	httpClient := &http.Client{
		Timeout: 30 * time.Minute,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true, // ⚠️ 跳过证书校验
			},
		},
	}
	return httpClient
}

func UpdateVersion(address, savePath string, callback func(message string)) {
	//slog.Info("Updating version", slog.String(address, savePath))
	resp, err := GetHttpClient().Get(address)
	result := utils.JsonObject{}
	if err != nil {
		result["code"] = -1
		result["message"] = "获取版本更新信息失败:" + err.Error()
		callbackResult(&result, callback)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		result["code"] = resp.StatusCode
		result["message"] = "获取版本更新信息失败！"
		callbackResult(&result, callback)
		return
	}
	if len(savePath) == 0 { //如果没有要求存储，则直接返回结果
		// 读取响应体为 string
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			result["code"] = -1
			result["message"] = "获取版本更新信息时，取响应内容失败！"
			callbackResult(&result, callback)
			return
		}
		// 传递原始 JSON 字符串
		callback(string(body))
	} else {
		filename := utils.CombinePath(savePath, "update.json")
		success := SaveFile(filename, resp.Body)
		if !success {
			result["code"] = -1
			result["message"] = "获取版本更新信息时，保存文件失败！"
			callbackResult(&result, callback)
			return
		}
		go DownloadNewVersion(address, savePath, callback)
	}
}

func DownloadNewVersion(address, savePath string, callback func(message string)) {
	u, err := url.Parse(address)
	result := utils.JsonObject{}
	jsonFile := utils.CombinePath(savePath, "update.json")
	updateJson := utils.JsonObject{}
	err = utils.LoadJson(jsonFile, &updateJson)
	if err != nil {
		result["code"] = -1
		result["message"] = "加载update.json失败:" + jsonFile
		callbackResult(&result, callback)
		return
	}
	code := utils.GetNumberFromMap(updateJson, "code", 0)
	if code != 0 {
		callbackResult(&updateJson, callback)
		return
	}
	data := utils.GetJsonObjectFromMap(updateJson, "data", utils.JsonObject{})
	files := utils.GetJsonArrayFromMap(data, "files", utils.JsonArray{})
	if len(files) == 0 {
		result["code"] = -1
		result["message"] = "从update.json加载的待更新文件列表数为0！"
		callbackResult(&result, callback)
		return
	}
	u.Path = utils.GetStringFromMap(data, "path", "")
	u.RawQuery = ""
	u.Fragment = ""
	for _, file := range files {
		obj := file.(map[string]any)
		if obj["action"].(string) != "delete" { //delete标记的跳过
			size := utils.GetNumberFromMap[int64](obj, "size", 0)
			if size > 0 { //文件大小为0，也跳过
				filePath := utils.GetStringFromMap(obj, "path", "")
				if len(filePath) > 0 { //文件路径为空也跳过
					fileName := utils.CombinePath(savePath, strings.TrimPrefix(strings.TrimPrefix(filePath, "CGTeamworkRH/"), "CGTeamworkRD/"))
					info, err1 := os.Stat(fileName)
					needDownload := false
					if err1 != nil {
						if os.IsNotExist(err1) { //文件不存在
							needDownload = true
						} else {
							slog.Error("文件下载时发生错误", slog.String(fileName, err1.Error()))
							continue
						}
					} else if info.Size() != size {
						needDownload = true
					}
					if needDownload {
						remoteUrl := utils.CombinePath(u.String(), filePath)
						Download(remoteUrl, fileName)
					}
				}
			}
		}
	}
	result["code"] = 0
	result["force"] = utils.GetNumberFromMap(data, "force", 0)
	result["message"] = "新版本已经下载到临时目录"
	callbackResult(&result, callback)
}

func Download(url, filename string) bool {
	resp, err := GetHttpClient().Get(url)
	if err != nil {
		slog.Error("文件下载失败", slog.String(url, err.Error()))
		return false
	}
	defer func(Body io.ReadCloser) {
		_ = Body.Close()
	}(resp.Body)
	// ✅ 加上状态码检查
	if resp.StatusCode != http.StatusOK {
		slog.Error("下载失败，状态码异常", slog.Int(url, resp.StatusCode))
		return false
	}
	return SaveFile(filename, resp.Body)
}

func SaveFile(filename string, src io.Reader) bool {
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
	wrote, err := io.Copy(f, src)
	if err != nil {
		slog.Error("写入文件发生错误", slog.String(filename, err.Error()))
		return false
	}
	if wrote == 0 {
		return false
	}
	return true
}
