package utils

import (
	"os"
	"path/filepath"
	"strings"
)

func GetWorkDirectory() (string, error) {
	return os.Getwd()
}

func GetServerRoot() (string, error) {
	return GetWorkDirectory()
}

// IsAbsolutePath 兼容 Windows 和 Unix 的绝对路径判断
func IsAbsolutePath(p string) bool {
	// Unix 风格: /test3
	if strings.HasPrefix(p, "/") {
		return true
	}
	// Windows 风格: \test3 或 C:\test3
	if strings.HasPrefix(p, "\\") {
		return true
	}
	if IsURL(p) { //是url也是绝对路径
		return true
	}
	return filepath.IsAbs(p)
}

// IsURL 判断是否是 URL
func IsURL(p string) bool {
	return strings.Index(p, "://") > 0
}

func CombinePath(paths ...string) string {
	length := len(paths)
	if length == 0 {
		return ""
	}
	result := strings.Trim(paths[length-1], " ")
	for i := length - 2; i >= 0; i-- {
		path := strings.Trim(paths[i], " ")
		if path == "" {
			continue
		}
		// ★ 如果当前段是绝对路径，重置结果
		if IsAbsolutePath(result) {
			break
		}
		if result == "" {
			result = path
		} else {
			if strings.HasPrefix(result, "?") || strings.HasPrefix(result, "#") {
				result = path + result
			} else {
				path = strings.TrimRight(strings.TrimRight(path, "/"), "\\")
				result = path + "/" + result
			}
		}
	}
	return result
	//if IsURL(result) {
	//	return result
	//}
	//return filepath.Clean(result) //不需要这个逻辑，外面按需调用
}

func CombineQueryString(params ...string) string {
	length := len(params)
	if length == 0 {
		return ""
	}
	result := strings.Trim(params[0], " ") //作为第一个参数，我们不检查是否包含？有或者没有都可以
	if strings.HasPrefix(result, "#") {    //但是如果第一个就是锚点，则直接返回了
		return result
	}
	for i := 1; i < length; i++ {
		param := strings.Trim(params[i], " ")
		if param == "" {
			continue
		}
		if result == "" {
			result = param
		} else {
			if strings.HasPrefix(param, "?") { //如果出现？号，我们仍需要这个参数？那么就去掉？号继续
				result = result + "&" + strings.Trim(param, "?")
			} else if strings.HasPrefix(param, "#") {
				result = result + param
				return result //如果出现#号，则说明已经地址结束
			} else {
				param = strings.Trim(param, "&")
				result = result + "&" + param
			}
		}
	}
	return result
}

// CheckAndCreatePath 确保目录存在，不存在则创建。返回是否为本次新建。
func CheckAndCreatePath(path string) (err error) {
	return os.MkdirAll(path, 0755)
}

func GetParent(filePath string) string {
	return filepath.Dir(filePath)
}
