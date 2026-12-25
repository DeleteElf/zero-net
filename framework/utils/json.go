package utils

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// JsonObject 定义JsonObject类型
type JsonObject map[string]interface{}

// JsonArray 定义JsonArray类型
type JsonArray []interface{}

// GetJsonObject 转成json对象
func GetJsonObject(str []byte) (JsonObject, error) {
	result := JsonObject{}
	err := GetObject(str, &result)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// GetJsonArray 转成json数组
func GetJsonArray(str []byte) (JsonArray, error) {
	result := JsonArray{}
	err := GetObject(str, &result)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// GetObject 数据转成对象
func GetObject(str []byte, v any) error {
	return json.Unmarshal(str, v)
}

// ToJsonByte 对象转成json数据
func ToJsonByte(v any) ([]byte, error) {
	return json.Marshal(v)
}

// ToJsonString 对象转成json字符串
func ToJsonString(v any) (string, error) {
	result, err := ToJsonByte(v)
	return string(result), err
}

func LoadJson(filename string, v any) error {
	data, err := os.ReadFile(filename)
	if err != nil {
		return err
	}
	return GetObject(data, v)
}

func ToNumber[T ~int | ~int8 | ~int16 | ~int32 | ~int64 | ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~float32 | ~float64](val any, defaultValue T) T {
	var result T
	switch v := val.(type) {
	case float64: // json.Unmarshal 默认解析为 float64
		result = T(v)
	case float32:
		result = T(v)
	case int:
		result = T(v)
	case int8:
		result = T(v)
	case int16:
		result = T(v)
	case int32:
		result = T(v)
	case int64:
		result = T(v)
	case uint:
		result = T(v)
	case uint8:
		result = T(v)
	case uint16:
		result = T(v)
	case uint32:
		result = T(v)
	case uint64:
		result = T(v)
	case json.Number: // json.Decoder.UseNumber() 时
		f, err := v.Float64()
		if err != nil {
			return defaultValue
		}
		result = T(f)
	default:
		return defaultValue
	}
	return result
}

func ToString(v any, defaultValue string) string {
	if v == nil {
		return defaultValue
	}
	switch val := v.(type) {
	case string:
		return val
	case fmt.Stringer:
		return val.String()
	default:
		return fmt.Sprintf("%v", val)
	}
}

func ToBool(v any, defaultValue bool) bool {
	if v != nil {
		switch val := v.(type) {
		case bool:
			return val
		default:
			dataStr := strings.ToLower(fmt.Sprintf("%v", val))
			if dataStr == "true" || dataStr == "1" {
				return true
			}
			return false
		}
	}
	return defaultValue
}

func GetNumberFromMap[T ~int | ~int8 | ~int16 | ~int32 | ~int64 | ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~float32 | ~float64,
	T1 ~map[string]interface{}](obj T1, key string, defaultValue T) T {
	v, ok := obj[key]
	if ok {
		return ToNumber[T](v, defaultValue)
	}
	return defaultValue
}

func GetStringFromMap[T ~map[string]interface{}](obj T, key, defaultValue string) string {
	return ToString(obj[key], defaultValue)
}
func GetBoolFromMap[T ~map[string]interface{}](obj T, key string, defaultValue bool) bool {
	return ToBool(obj[key], defaultValue)
}

func GetJsonObjectFromMap[T ~map[string]interface{}](obj T, key string, defaultValue JsonObject) JsonObject {
	switch val := obj[key].(type) {
	case JsonObject:
		return val
	case map[string]interface{}:
		return val
	default:
		return defaultValue
	}
}

func GetJsonArrayFromMap[T ~map[string]interface{}](obj T, key string, defaultValue JsonArray) JsonArray {
	switch val := obj[key].(type) {
	case JsonArray:
		return val
	case []interface{}:
		return val
	default:
		return defaultValue
	}
}

func GetNumberFromArray[T ~int | ~int8 | ~int16 | ~int32 | ~int64 | ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~float32 | ~float64,
	T1 ~[]interface{}](obj T1, index int, defaultValue T) T {
	if index >= 0 && index < len(obj)-1 {
		v := obj[index]
		return ToNumber[T](v, defaultValue)
	}
	return defaultValue
}

func GetStringFromArray[T ~[]interface{}](obj T, index int, defaultValue string) string {
	return ToString(obj[index], defaultValue)
}
func GetBoolFromArray[T ~[]interface{}](obj T, index int, defaultValue bool) bool {
	return ToBool(obj[index], defaultValue)
}

func GetJsonObjectFromArray[T ~[]interface{}](obj T, index int, defaultValue JsonObject) JsonObject {
	switch val := obj[index].(type) {
	case JsonObject:
		return val
	case map[string]interface{}:
		return val
	default:
		return defaultValue
	}
}
func GetJsonArrayFromArray[T ~[]interface{}](obj T, index int, defaultValue JsonArray) JsonArray {
	switch val := obj[index].(type) {
	case JsonArray:
		return val
	case []interface{}:
		return val
	default:
		return defaultValue
	}
}
