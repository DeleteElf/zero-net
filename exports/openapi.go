package exports

/*
#cgo CFLAGS: -I ../output

#include <string.h>
#include "net.h"
*/
import "C"
import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"strings"
	"time"
	"unsafe"

	"github.com/DeleteElf/zero-net/agent"
	"github.com/DeleteElf/zero-net/client"
	"github.com/DeleteElf/zero-net/framework"
	"github.com/DeleteElf/zero-net/framework/network"
	"github.com/DeleteElf/zero-net/framework/utils"
	"github.com/DeleteElf/zero-net/server"
	"github.com/DeleteElf/zero-net/version"
	"github.com/DeleteElf/zero-net/websocket"
)

func FromBytes(data *C.NetworkData) []byte {
	if data.ptr != nil && data.len > 0 {
		return (*[1 << 30]byte)(unsafe.Pointer(data.ptr))[:data.len:data.len]
	}
	return []byte{}
}

var serverCtx *server.Server
var clientCtx *client.Client
var managerCtx *agent.ManagePlatform
var socketMap map[string]*network.Socket

//var channelCaseList []reflect.SelectCase //这个如果没有每次重新构建，似乎有问题

var g_log_level int = -1

type logCallbackWriter struct{}

func (logCallbackWriter) Write(p []byte) (n int, err error) {
	C.callMessageCallback(logCallback, C.CString(string(p)))
	return len(p), nil
}

var logCallback C.MessageCallback

// SafeWrapper 捕捉 Panic 并将带有具体行号的 Stack Trace 写入日志
func SafeWrapper() {
	//没有致命问题时，不需要执行这个！！！
	//if r := recover(); r != nil {
	//	stackInfo := fmt.Sprintf("=== Go DLL Panic Captured ===\nError: %v\nStack Trace:\n%s\n=============================\n", r, string(debug.Stack()))
	//	slog.Error(stackInfo)
	//}
}

//export InitLogCallback
func InitLogCallback(level C.int, callback C.MessageCallback) {
	defer SafeWrapper()
	g_log_level = int(level)
	slogLevel := slog.LevelInfo
	switch level {
	case C.LevelFatal:
		slogLevel = slog.LevelError
	case C.LevelError:
		slogLevel = slog.LevelError
	case C.LevelWarn:
		slogLevel = slog.LevelWarn
	case C.LevelInfo:
		slogLevel = slog.LevelInfo
	case C.LevelDebug:
		slogLevel = slog.LevelDebug
	}
	logCallback = callback
	utils.InitLog(slogLevel, logCallbackWriter{})
}

//export InitNetwork
func InitNetwork() C.int {
	defer SafeWrapper()
	slog.Info("log", slog.Int("level", g_log_level))
	if g_log_level < 0 {
		utils.InitLog(slog.LevelDebug, nil)
	}
	utils.InitProcess()
	socketMap = make(map[string]*network.Socket) //初始化全局链路缓存
	return C.Success
}

var onAcceptSocket C.MessageCallback

//export SetOnAcceptSocketCallback
func SetOnAcceptSocketCallback(callback C.MessageCallback) C.int {
	defer SafeWrapper()
	if onAcceptSocket != nil && callback != nil {
		return C.ErrorParam
	}
	if serverCtx == nil {
		slog.Warn("请先创建服务端实例！")
		return C.ErrorContext
	}
	onAcceptSocket = callback
	return C.Success
}

var onDisConnected C.MessageCallback

//export SetOnDisConnectedCallback
func SetOnDisConnectedCallback(callback C.MessageCallback) C.int {
	defer SafeWrapper()
	if onDisConnected != nil && callback != nil {
		return C.ErrorParam
	}
	if serverCtx == nil {
		slog.Warn("请先创建服务端实例！")
		return C.ErrorContext
	}
	onDisConnected = callback
	return C.Success
}

//export SetOnFrameLostCallback
func SetOnFrameLostCallback(callback C.FrameLostCallback) C.int {
	defer SafeWrapper()
	if clientCtx == nil {
		slog.Warn("请先创建客户端实例！")
		return C.ErrorContext
	}
	if clientCtx.Socket == nil {
		slog.Warn("客户端未建立连接！")
		return C.ErrorContext
	}
	for i, channel := range clientCtx.Socket.StreamChannels {
		if clientCtx.Socket.StreamConfigs[i].FecEnableLevel != network.FecDisabled && clientCtx.Socket.StreamConfigs[i].Type == network.Video {
			slog.Debug("注册帧丢失事件！")
			channel.OnFrameLost = func(ssrc uint8, startFrameIndex uint32, endFrameIndex uint32) {
				C.callFrameLostCallback(callback, C.int(ssrc), C.int(startFrameIndex), C.int(endFrameIndex))
			}
		}
	}
	return C.Success
}

//export ClientClose
func ClientClose() C.int {
	defer SafeWrapper()
	if clientCtx == nil {
		//slog.Warn("未检索到有效的客户端！")
		return C.ErrorContext
	}
	_ = clientCtx.Close()
	clientCtx = nil
	return C.Success
}

//export ClientConnect
func ClientConnect(channelCount C.int, config *C.NetworkData) C.int {
	defer SafeWrapper()
	if config == nil {
		return C.ErrorParam
	}
	cfg := FromBytes(config)
	slog.Debug("客户端启动参数", slog.Any("config", cfg))
	jsonObject, err := utils.GetJsonObject(cfg)
	if err != nil {
		return C.ErrorParam
	}
	address := jsonObject["address"].(string)
	id := jsonObject["id"].(string)
	networkType := jsonObject["networkType"].(string)
	if networkType != network.STREAM_NETWORK_UDP {
		return C.ErrorParam
	}
	socketConnectedCallback := func(sock *network.Socket) {
		if clientCtx.SupportFec {
			slog.Debug("客户端启用了Fec解包支持！")
			for i := 0; i < sock.ChannelCount; i++ {
				sock.StreamConfigs[i].SetStreamType(network.StreamType(i)) //设置通道媒体类型
				sock.StreamConfigs[i].FecPacketSize = clientCtx.FecBlockSize
			}
		}
	}

	if jsonObject["proxy_id"] != nil { //如果配置了代理，则使用代理
		request := &agent.Requst{
			Proxy:   true,
			NetType: networkType,
			CliId:   id,
		}
		request.ProxyId = jsonObject["proxy_id"].(string)
		request.Token = jsonObject["token"].(string)
		request.DevId = jsonObject["dev_id"].(string)
		request.MgrAddr = jsonObject["mgr_addr"].(string)

		proxy, err := agent.GetProxy(request)
		if err != nil {
			return C.ErrorParam
		}
		proxy.ProxyAddr = proxy.ProxyExternalIp + ":" + proxy.ProxyExternalPort //使用外网地址连接
		clientCtx = client.NewClient(proxy.ProxyAddr, request.CliId)            //尝试连接本机服务
		cfg := &agent.Config{
			Version:  "1",
			SignSalt: "2fbbdf99eae1675484a48e8310db1ee42d3bd6fdbc5e3f3755af848b23cc9817",
		}
		if jsonObject["fec"] != nil {
			clientCtx.SupportFec = jsonObject["fec"].(bool)
			if jsonObject["fec_bs"] != nil {
				clientCtx.FecBlockSize = uint16(jsonObject["fec_bs"].(float64))
			}
			if jsonObject["fec_min_pkts"] != nil {
				clientCtx.FecMinRequiredPackets = int(jsonObject["fec_min_pkts"].(float64))
			}
		}
		clientCtx.OnSocketConnected = socketConnectedCallback
		agt, err := agent.NewAgent(clientCtx.ServerAddress, uint32(proxy.Idx), 0, cfg)
		if err == nil && agt != nil {
			sock := agt.Socket
			clientCtx.NetConn = sock //代理实际使用的socket与实际使用的连接，不是同个对象，这里需要区分
			err = clientCtx.ConnectToNet(3, sock.Conn, agt.RemoteAddress, func(sock *network.Socket) {
				if agt.Socket != nil {
					slog.Debug("正在与代理断开连接...")
					_ = agt.Socket.Close()
				}
				if onDisConnected != nil {
					C.callMessageCallback(onDisConnected, C.CString(sock.Id))
				}
			}, true)
			if err != nil {
				slog.Debug("网络连接发生错误...", slog.Any("err", err))
				return C.Error
			} //创建udp网络
		}
	} else {
		clientCtx = client.NewClient(address, id) //尝试连接本机服务
		if jsonObject["fec"] != nil {
			clientCtx.SupportFec = jsonObject["fec"].(bool)
			if jsonObject["fec_bs"] != nil {
				clientCtx.FecBlockSize = uint16(jsonObject["fec_bs"].(float64))
			}
			if jsonObject["fec_min_pkts"] != nil {
				clientCtx.FecMinRequiredPackets = int(jsonObject["fec_min_pkts"].(float64))
			}
		}
		clientCtx.OnSocketConnected = socketConnectedCallback
		if jsonObject["stun"] != nil && len(jsonObject["stun"].(string)) > 0 &&
			jsonObject["mgr_addr"] != nil && jsonObject["token"] != nil &&
			jsonObject["dev_id"] != nil {
			token := jsonObject["token"].(string)
			url := fmt.Sprintf("%s/ice?device_id=%s",
				jsonObject["mgr_addr"].(string), jsonObject["dev_id"].(string))
			clientCtx.Stun = strings.Split(jsonObject["stun"].(string), ",")
			offer, err := clientCtx.DetectStunByDefault()
			data := utils.JsonObject{}
			data["type"] = "offer"
			data["sdp"] = offer //"a=candidate:1 1 UDP 2130706431 " + remoteAddress + " " + strconv.Itoa(port) + " typ srflx raddr " + localIp + " rport " + strs[len(strs)-1]
			clientCtx.IceLocalInfo = data
			jsonData, err := utils.ToJsonString(data)
			body, err := network.HttpRequest(url, http.MethodPost, token, bytes.NewBufferString(jsonData))
			if err != nil {
				slog.Error("读取http应答的body出错！", slog.Any("err", err))
			}
			slog.Info("收到http应答：", slog.String("body", string(body)))
			result, err := utils.GetJsonObject(body)
			if result["data"] != nil {
				answer := result["data"].(map[string]interface{})
				if answer["sdp"] != nil {
					conn, addr := clientCtx.PunchHole(answer["sdp"].(string), 30*time.Second, false)
					clientCtx.NetConn = conn
					err = clientCtx.ConnectToNet(3, nil, addr, func(sock *network.Socket) {
						if onDisConnected != nil {
							C.callMessageCallback(onDisConnected, C.CString(sock.Id))
						}
					}, true)
					if err != nil {
						slog.Error("客户端穿墙连接失败", slog.Any("err", err))
						return C.Error
					}
				}
			}
		} else {
			err = clientCtx.Connect(int(channelCount), network.STREAM_NETWORK_UDP, func(sock *network.Socket) {
				if onDisConnected != nil {
					C.callMessageCallback(onDisConnected, C.CString(sock.Id))
				}
			}) //创建udp网络
			if err != nil {
				slog.Error("客户端连接失败", slog.Any("err", err))
				return C.Error
			}
		}
	}
	slog.Info("客户端连接成功！", slog.Int("通道数", clientCtx.Socket.ChannelCount))
	return C.Success
}

func socketChannelReceive(ctx framework.Closeable, socket *network.Socket, channelId int, data *C.NetworkData) C.int {
	if socket == nil {
		return C.Closed
	}
	if socket.IsClosed() {
		return C.Closed
	}
	_, err := socket.ReceiveDataToStreamReader(channelId) //这个会等待数据到达
	if err != nil {
		slog.Warn(err.Error())
		return C.ErrorClose
	}
	if ctx == nil {
		return C.Closed
	}
	if ctx.IsClosed() {
		return C.Closed
	}
	if socket.IsClosed() {
		return C.Closed
	}
	if len(socket.StreamChannels) == 0 || socket.StreamChannels[channelId] == nil {
		return C.Closed
	}
	channel := socket.StreamChannels[channelId]
	if channel == nil {
		return C.Closed
	}
	stream := channel.BufferStream
	if stream == nil {
		return C.ErrorBuffer
	}
	bufferMaxSize := int(data.len)
	copySize := stream.Size - stream.Offset //拷贝大小
	if bufferMaxSize > 0 {                  //如果上层要求指定大小
		copySize = min(copySize, bufferMaxSize) //修改成根据缓冲区大小来读取数据
	}
	if copySize > 0 {
		if data.ptr != nil { //将数据写入c++的byte[]中
			switch t := stream.Reader.(type) {
			case *net.Buffers:
				totalSize := 0
				count := len(*t)
				for i := stream.Index; i < count; i++ {
					buffer := (*t)[i]
					size := len(buffer)
					dst := unsafe.Pointer(uintptr(unsafe.Pointer(data.ptr)) + uintptr(totalSize))
					C.memcpy(dst, unsafe.Pointer(&buffer[0]), C.size_t(size))
					totalSize += size
				}
				if copySize != totalSize {
					slog.Debug("拷贝大小发生错误", slog.Int("通道", channelId), slog.Int("目标大小", copySize), slog.Int("实际大小", totalSize),
						slog.Int("流偏移", stream.Offset), slog.Int("流大小", stream.Size), slog.Int("上层缓冲区大小", bufferMaxSize))
				}
			case *bytes.Buffer:
				buffer := t.Bytes()
				dst := unsafe.Pointer(data.ptr)
				C.memcpy(dst, unsafe.Pointer(&buffer[stream.Offset]), C.size_t(copySize))
			case io.WriterTo: //所有实现写入的，直接写 ,todo: 这边一直报错，有问题，使用bytes.buffer直接拿指针处理,代码复杂度也更低
				slog.Error("未支持的数据格式")
				return C.ErrorBuffer
				//writer := &CWriter{Ptr: unsafe.Pointer(data.ptr), CopySize: copySize, BufferOffset: stream.Offset}
				//count, err := t.WriteTo(writer)
				//if err != nil {
				//	slog.Debug("写入目标对象时发生错误", slog.Int("通道", channelId), slog.Int("目标大小", copySize), slog.Int64("实际大小", count),
				//		slog.Int("流偏移", stream.Offset), slog.Int("流大小", stream.Size), slog.Int("上层缓冲区大小", bufferMaxSize))
				//	return C.ErrorBuffer
				//}
				//if channelId == 2 {
				//	slog.Debug("写入目标对象成功", slog.Int("通道", channelId), slog.Int("目标大小", copySize), slog.Int64("实际大小", count),
				//		slog.Int("流偏移", stream.Offset), slog.Int("流大小", stream.Size), slog.Int("上层缓冲区大小", bufferMaxSize))
				//}
				//copySize = int(count) //将实际写入的数量更新给offset，以实现继续读取的功能
			case io.Reader: //用来兜底
				slog.Error("未支持的数据格式")
				return C.ErrorBuffer
			default: //对一维数组进行支持或普通reader进行支持 主要是 bytes.Reader
				slog.Error("未支持的数据格式")
				return C.ErrorBuffer
			}
		} else { //将整个数据提交给c++
			slog.Error("请在上层分配缓存交换区大小")
			//buffer, err := io.ReadAll(stream.Reader)
			//if err != nil {
			//	return C.ErrorBuffer
			//}
			//data.ptr = (*C.char)(unsafe.Pointer(C.CBytes(buffer)))
			return C.ErrorParam
		}
		data.len = C.int(copySize)
		stream.Offset += copySize
	}
	if bufferMaxSize > 0 && stream.Offset >= stream.Size && channelId < socket.ChannelCount {
		//slog.Debug("清空流缓冲数据块", slog.Any("Offset", stream.Offset), slog.Any("Size", stream.Size), slog.Any("读取的缓存大小", bufferMaxSize))
		channel.BufferStream = nil
	}
	return C.Success
}

//export ClientChannelReceive
func ClientChannelReceive(chnIdx C.int, data *C.NetworkData) C.int {
	defer SafeWrapper()
	//基于通道的读取方式，严格按外部提供的缓存大小来操作
	if data == nil {
		return C.ErrorParam
	}
	if clientCtx == nil {
		slog.Warn("请先连接服务端！")
		return C.ErrorContext
	}
	if clientCtx.IsClosed() {
		//slog.Warn("请先连接服务端！")
		return C.Closed
	}
	if clientCtx.Socket == nil {
		return C.Closed
	}
	socket := clientCtx.Socket
	channelId := int(chnIdx)
	return socketChannelReceive(clientCtx, socket, channelId, data)
	//_, err := socket.ReceiveDataToBuffer(channelId) //这个会卡住等待
	//if err != nil {
	//	slog.Warn(err.Error())
	//	return C.ErrorClose
	//}
	//if clientCtx == nil {
	//	return C.Closed
	//}
	//if clientCtx.IsClosed() {
	//	return C.Closed
	//}
	//if clientCtx.Socket == nil {
	//	return C.Closed
	//}
	//if socket.IsClosed() {
	//	return C.Closed
	//}
	//if len(socket.StreamChannels) == 0 || socket.StreamChannels[channelId] == nil {
	//	return C.Closed
	//}
	//channel := socket.StreamChannels[channelId]
	//if channel == nil {
	//	return C.Closed
	//}
	//buffer := channel.Buffer
	//if buffer == nil {
	//	return C.ErrorBuffer
	//}
	////这一段的逻辑 也可以使用bufio.Reader来实现，如果是纯go，更佳，但我们需要转C，自己实现的逻辑性能更佳
	//bufferSize := len(buffer.Data)
	//bufferMaxSize := int(data.len)
	//copySize := min(bufferSize-buffer.Offset, bufferMaxSize) //修改成根据缓冲区大小来读取数据
	//if copySize > 0 {
	//	C.memcpy(unsafe.Pointer(data.Ptr), unsafe.Pointer(&buffer.Data[buffer.Offset]), C.size_t(copySize))
	//	data.len = C.int(copySize)
	//	buffer.Offset += copySize
	//}
	//if buffer.Offset >= bufferSize && channelId < socket.ChannelCount {
	//	channel.Buffer = nil
	//}
	//return C.Success
}

//export ClientChannelSend
func ClientChannelSend(chnIdx C.int, data *C.NetworkData) C.int {
	defer SafeWrapper()
	if data == nil {
		return C.ErrorParam
	}
	if clientCtx == nil {
		slog.Warn("请先连接服务端！")
		return C.ErrorContext
	}
	success, err := clientCtx.Send(int(chnIdx), FromBytes(data))
	if err != nil {
		//slog.Error("客户端发送数据发生错误", slog.Any("err", err))
		return C.Error
	}
	if success {
		return C.Success
	}
	return C.Closed
}

//export ClientChannelClose
func ClientChannelClose(chnIdx C.int) C.int {
	defer SafeWrapper()
	if clientCtx == nil {
		//slog.Warn("未检索到有效的客户端！")
		return C.ErrorContext
	}
	clientCtx.CloseChannel(int(chnIdx))
	count := 0
	if clientCtx.Socket != nil {
		socket := clientCtx.Socket
		for _, channel := range socket.StreamChannels {
			if channel != nil {
				count++
			}
		}
	}
	if count == 0 {
		_ = clientCtx.Close()
		return C.Closed
	}
	return C.Success
}

//export ServerCreate
func ServerCreate(config *C.NetworkData) C.int {
	defer SafeWrapper()
	if config == nil {
		return C.ErrorParam
	}
	cfg := FromBytes(config)
	slog.Debug("服务端启动参数", slog.Any("config", cfg))
	jsonObject, err := utils.GetJsonObject(cfg)
	if err != nil {
		return C.ErrorParam
	}
	address := jsonObject["address"].(string)
	networkType := jsonObject["networkType"].(string)
	if networkType != network.STREAM_NETWORK_UDP {
		return C.ErrorParam
	}
	if jsonObject["stun"] != nil && len(jsonObject["stun"].(string)) > 0 {
		serverCtx = server.NewServer(nil, false)
		//serverCtx.Stun = []string{"stun:stun.l.google.com:19302"}
		serverCtx.Stun = strings.Split(jsonObject["stun"].(string), ",")
		answer, _ := serverCtx.DetectStunByDefault()
		localInfo := utils.JsonObject{}
		localInfo["type"] = "answer"
		localInfo["sdp"] = answer
		serverCtx.IceLocalInfo = localInfo
	} else {
		serverCtx = server.NewServerByAddress(address) //尝试连接本机服务
	}
	if jsonObject["fec"] != nil {
		serverCtx.SupportFec = jsonObject["fec"].(bool)
		if jsonObject["fec_bs"] != nil {
			serverCtx.FecBlockSize = uint16(jsonObject["fec_bs"].(float64))
		}
		if jsonObject["fec_min_pkts"] != nil {
			serverCtx.FecMinRequiredPackets = int(jsonObject["fec_min_pkts"].(float64))
		}
	}
	serverCtx.OnAcceptSocket = func(sock *network.Socket) {
		socketMap[sock.Id] = sock
		if serverCtx.SupportFec {
			slog.Debug("服务端直连模式启用了Fec解包支持！")
			for i := 0; i < sock.ChannelCount; i++ {
				sock.StreamConfigs[i].SetStreamType(network.StreamType(i))   //设置通道媒体类型
				sock.StreamConfigs[i].FecPacketSize = serverCtx.FecBlockSize //将video流的fec块大小设定好
			}
		}
		if onAcceptSocket != nil {
			C.callMessageCallback(onAcceptSocket, C.CString(sock.Id))
		}
	}
	serverCtx.OnSocketDisConnected = func(sock *network.Socket) {
		if onDisConnected != nil {
			C.callMessageCallback(onDisConnected, C.CString(sock.Id))
		}
		delete(socketMap, sock.Id)
	}
	return C.Success
}

//export ServerClose
func ServerClose() C.int {
	defer SafeWrapper()
	onAcceptSocket = nil
	socketMap = make(map[string]*network.Socket) //清空map
	if managerCtx != nil {
		_ = managerCtx.Close()
		managerCtx = nil
	}
	if serverCtx != nil {
		_ = serverCtx.Close()
		serverCtx = nil
	}
	return C.Success
}

//export ServerStartListen
func ServerStartListen() C.int {
	defer SafeWrapper()
	if serverCtx == nil {
		slog.Warn("未检测到有效的服务上下文！")
		return C.ErrorContext
	}
	if len(serverCtx.Stun) == 0 { //如果使用防火墙穿透，不在这里启动！
		go serverCtx.StartListen(func(sock *network.Socket) {
			if onDisConnected != nil {
				C.callMessageCallback(onDisConnected, C.CString(sock.Id))
			}
		})
	}
	return C.Success
}

//export ServerSocketClose
func ServerSocketClose(clientId *C.char) C.int {
	defer SafeWrapper()
	if serverCtx == nil {
		slog.Warn("未检测到有效的服务上下文！")
		return C.ErrorContext
	}
	cliId := C.GoString(clientId)
	if len(cliId) == 0 {
		return C.ErrorParam
	}
	err := serverCtx.CloseSocket(cliId)
	if err != nil {
		slog.Warn("关闭socket失败！")
		return C.ErrorClose
	}
	slog.Debug("socket执行关闭逻辑完成")
	return C.Success
}

//export ServerSocketSend
func ServerSocketSend(clientId *C.char, chnIdx C.int, data *C.NetworkData) C.int {
	defer SafeWrapper()
	if data == nil {
		return C.ErrorParam
	}
	if serverCtx == nil {
		//slog.Warn("请先创建服务端实例！")
		return C.ErrorContext
	}
	cliId := C.GoString(clientId)
	if len(cliId) == 0 {
		return C.ErrorParam
	}
	sock := socketMap[cliId] //  serverCtx.GetSocket(cliId)
	if sock == nil {
		return C.ErrorSocket
	}
	success, err := sock.Send(int(chnIdx), FromBytes(data))
	if err != nil {
		return C.ErrorClose
	}
	if success {
		return C.Success
	}
	return C.Closed
}

// var currentBuffer *network.StreamChannelData
var currentStream *network.DataStream

//export ServerSocketReceive
func ServerSocketReceive(data *C.ClientData) C.int {
	defer SafeWrapper()
	if data == nil {
		return C.ErrorParam
	}
	if serverCtx == nil && managerCtx == nil {
		slog.Warn("未检测到有效的服务上下文！")
		return C.ErrorContext
	}
	for {
		if serverCtx != nil && serverCtx.IsClosed() { //如果等待的过程，结束了，则退出
			return C.ErrorContext
		}
		if len(socketMap) == 0 { //如果还没有接入，则执行等待
			time.Sleep(time.Millisecond)
			continue
		}
		break //正式工作
	}
	if currentStream == nil {
		count := 0
		for _, sock := range socketMap {
			count += sock.ChannelCount
		}
		channelCaseList := make([]reflect.SelectCase, count)
		index := 0
		for _, sock := range socketMap {
			for i := 0; i < sock.ChannelCount; i++ {
				channelCaseList[index] = reflect.SelectCase{Dir: reflect.SelectRecv,
					Chan: reflect.ValueOf(sock.StreamChannels[i].DataStreamChannel)}
				index++
			}
		}
		if index > 0 {
			_, value, ok := reflect.Select(channelCaseList) //执行监听所有通道
			if !ok {
				return C.ErrorClose
			}
			stream := value.Interface().(network.DataStream)
			currentStream = &stream
		} else {
			slog.Debug("获取到的通道数量为0！")
			return C.ErrorBuffer
		}
	}
	if currentStream.Size == 0 {
		slog.Debug("获取到缓存大小异常")
		return C.ErrorBuffer
	}
	data.index = C.int(currentStream.ChannelId)
	data.id = C.CString(currentStream.ClientId)
	bufferMaxSize := int(data.len)
	copySize := currentStream.Size - currentStream.Offset //拷贝大小
	if bufferMaxSize > 0 {                                //将数据写入c++的byte[]中
		copySize = min(copySize, bufferMaxSize) //修改成根据缓冲区大小来读取数据
		goBuf := unsafe.Slice((*byte)(unsafe.Pointer(data.ptr)), int(copySize))
		_, err := io.ReadFull(currentStream.Reader, goBuf)
		if err != nil && err != io.EOF && !errors.Is(err, io.ErrUnexpectedEOF) {
			return C.ErrorBuffer // 读取失败
		}
		//C.memcpy(unsafe.Pointer(data.Ptr), unsafe.Pointer(&buffer.Data[buffer.Offset]), C.size_t(copySize))
	} else { //将整个数据提交给c++
		buffer, err := io.ReadAll(currentStream.Reader)
		if err != nil {
			return C.ErrorBuffer
		}
		data.ptr = (*C.char)(unsafe.Pointer(C.CBytes(buffer)))
	}
	data.len = C.int(copySize)
	currentStream.Offset += copySize
	if currentStream.Offset >= currentStream.Size {
		currentStream = nil
	}

	//bufferSize := len(currentBuffer.Data)
	//if bufferMaxSize == -1 { //为支持零拷贝，这里提供外部提供-1缓冲区长度的支持
	//	bufferMaxSize = bufferSize
	//	copySize := min(bufferSize-currentBuffer.Offset, bufferMaxSize) //考虑到外部输入可能书写不严谨，零拷贝支持提供剩余的缓存
	//	data.Ptr = (*C.char)(unsafe.Pointer(uintptr(unsafe.Pointer(&currentBuffer.Data[0])) + uintptr(currentBuffer.Offset)))
	//	data.len = C.int(copySize)
	//} else {
	//	copySize := min(bufferSize-currentBuffer.Offset, bufferMaxSize) //修改成根据缓冲区大小来读取数据
	//	C.memcpy(unsafe.Pointer(data.Ptr), unsafe.Pointer(uintptr(unsafe.Pointer(&currentBuffer.Data[0]))+uintptr(currentBuffer.Offset)), C.size_t(copySize))
	//	data.len = C.int(copySize)
	//}
	//currentBuffer.Offset += int(data.len)
	//if currentBuffer.Offset >= bufferSize {
	//	currentBuffer = nil
	//}
	return C.Success
}

//export ServerSocketChannelReceive
func ServerSocketChannelReceive(clientId *C.char, chnIdx C.int, data *C.NetworkData) C.int {
	defer SafeWrapper()
	if data == nil {
		return C.ErrorParam
	}
	if serverCtx == nil {
		slog.Warn("未检测到有效的服务上下文！")
		return C.ErrorContext
	}
	cliId := C.GoString(clientId)
	if len(cliId) == 0 {
		return C.ErrorParam
	}
	sock := serverCtx.GetSocket(cliId)
	if sock == nil {
		return C.ErrorSocket
	}
	channelIndex := int(chnIdx)
	return socketChannelReceive(serverCtx, sock, channelIndex, data)
	//
	//_, err := sock.ReceiveDataToBuffer(channelIndex) //这个会卡住等待
	//if err != nil {
	//	slog.Warn(err.Error())
	//	return C.ErrorClose
	//}
	//if sock.IsClosed() { //优化如果过程中断开后继续
	//	return C.Closed
	//}
	//if channelIndex >= sock.ChannelCount { //到这边说明是已经关闭了
	//	return C.Closed
	//}
	//buffer := sock.StreamChannels[channelIndex].Buffer
	////*chnIdx = C.int(currentBuffer.ChannelId)
	//bufferSize := len(buffer.Data)
	//bufferMaxSize := int(data.len)
	//if bufferMaxSize == -1 { //为支持零拷贝，这里提供外部提供-1缓冲区长度的支持
	//	bufferMaxSize = bufferSize
	//	copySize := min(bufferSize-buffer.Offset, bufferMaxSize) //考虑到外部输入可能书写不严谨，零拷贝支持提供剩余的缓存
	//	data.Ptr = (*C.char)(unsafe.Pointer(uintptr(unsafe.Pointer(&buffer.Data[0])) + uintptr(buffer.Offset)))
	//	data.len = C.int(copySize)
	//} else {
	//	copySize := min(bufferSize-buffer.Offset, bufferMaxSize) //修改成根据缓冲区大小来读取数据
	//	C.memcpy(unsafe.Pointer(data.Ptr), unsafe.Pointer(uintptr(unsafe.Pointer(&buffer.Data[0]))+uintptr(buffer.Offset)), C.size_t(copySize))
	//	data.len = C.int(copySize)
	//}
	//buffer.Offset += int(data.len)
	//if buffer.Offset >= bufferSize {
	//	sock.StreamChannels[channelIndex].Buffer = nil
	//}
	//return C.Success
}

//region 代理相关

//export ProxyServerCreate
func ProxyServerCreate(config *C.NetworkData) C.int {
	defer SafeWrapper()
	if config == nil {
		return C.ErrorParam
	}
	cfg := FromBytes(config)
	slog.Debug("代理启动参数", slog.Any("config", cfg))
	jsonObject, err := utils.GetJsonObject(cfg)
	if err != nil {
		return C.ErrorParam
	}
	data := jsonObject["data"].(map[string]interface{})
	if data == nil {
		return C.ErrorParam
	}
	if managerCtx != nil && !managerCtx.IsClosed() {
		return C.Success
	}
	url := fmt.Sprintf("%s/device?type=proxy&apikey=%s",
		jsonObject["mgr_addr"].(string), jsonObject["apikey"].(string))
	managerCtx = agent.NewManagePlatform(&agent.Config{
		MgrAddr:  url,
		Hearts:   50,
		Data:     data,
		Version:  "1",
		SignSalt: "2fbbdf99eae1675484a48e8310db1ee42d3bd6fdbc5e3f3755af848b23cc9817",
	})
	if managerCtx == nil {
		return C.ErrorContext
	}
	managerCtx.OnAgentServerCreated = func(a *agent.Agent) {
		//slog.Debug("正在为代理服务执行配置：", slog.Any("config", a.Config))
		json := a.Config.Data
		if json["fec"] != nil {
			//slog.Debug("正在为代理服务配置fec：", slog.Any("fec", json))
			a.Server.SupportFec = json["fec"].(bool)
			if json["fec_bs"] != nil {
				a.Server.FecBlockSize = uint16(json["fec_bs"].(float64))
			}
			if json["fec_min_pkts"] != nil {
				a.Server.FecMinRequiredPackets = int(json["fec_min_pkts"].(float64))
			}
		}
	}
	go func() {
		for {
			if managerCtx == nil || managerCtx.IsClosed() { //如果服务已经关闭，则不再继续连接管理平台
				break
			}
			managerCtx.ConnectToPlatform()
			go managerCtx.Hearts() //维持心跳
			err1 := managerCtx.ListenAgentConnect(func(sock *network.Socket) {
				socketMap[sock.Id] = sock
				slog.Debug("新的客户端接入：", slog.String("id", sock.Id))
				if serverCtx.SupportFec {
					slog.Debug("服务端代理模式启用了Fec解包支持！")
					for i := 0; i < sock.ChannelCount; i++ {
						sock.StreamConfigs[i].SetStreamType(network.StreamType(i))   //设置通道媒体类型
						sock.StreamConfigs[i].FecPacketSize = serverCtx.FecBlockSize //将video流的fec块大小设定好
					}
				}
				if onAcceptSocket != nil {
					C.callMessageCallback(onAcceptSocket, C.CString(sock.Id))
				}
			}, func(sock *network.Socket) {
				if onDisConnected != nil {
					C.callMessageCallback(onDisConnected, C.CString(sock.Id))
				}
				delete(socketMap, sock.Id)
			})
			if err1 != nil {
				if managerCtx == nil || managerCtx.IsClosed() {
					break
				}
				slog.Debug("监听管理平台的websocket发生错误，3秒后重试！", slog.Any("err", err1))
				time.Sleep(3 * time.Second)
			}
		}
		slog.Debug("监听管理平台的协程已退出！")
	}()
	return C.Success
}

//export ProxyServerSocketClose
func ProxyServerSocketClose(clientId *C.char) C.int {
	defer SafeWrapper()
	if managerCtx == nil {
		slog.Warn("未检测到有效的服务上下文！")
		return C.ErrorContext
	}
	cliId := C.GoString(clientId)
	if len(cliId) == 0 {
		return C.ErrorParam
	}
	svr := managerCtx.GetServer(cliId)
	if svr == nil {
		return C.ErrorParam
	}
	err := svr.CloseSocket(cliId)
	if err != nil {
		slog.Warn("关闭socket失败！")
		return C.ErrorClose
	}
	slog.Debug("socket执行关闭逻辑完成")
	return C.Success
}

//endregion
//region websocket相关

var websocketClient *websocket.Client

//export WebSocketCreate
func WebSocketCreate() C.int {
	defer SafeWrapper()
	websocketClient = websocket.NewClient()
	return C.Success
}

//export WebSocketConnect
func WebSocketConnect(config *C.NetworkData) C.int {
	defer SafeWrapper()
	if config == nil {
		return C.ErrorParam
	}
	jsonObject, err := utils.GetJsonObject(FromBytes(config))
	if err != nil {
		return C.ErrorParam
	}
	url := jsonObject["url"].(string)
	heartMessage := websocket.DefaultHeartMessage
	if jsonObject["heart"] != nil {
		heartMessage = jsonObject["heart"].(string)
	}
	err = websocketClient.Connect(url, heartMessage)
	if err != nil {
		return C.Error
	}
	return C.Success
}

//export WebSocketClose
func WebSocketClose() C.int {
	defer SafeWrapper()
	if websocketClient != nil {
		_ = websocketClient.Close()
		websocketClient = nil
	}
	return C.Success
}

//export WebSocketSend
func WebSocketSend(msg *C.char) C.int {
	defer SafeWrapper()
	if websocketClient != nil && !websocketClient.IsClosed() {
		_ = websocketClient.Send(C.GoString(msg))
		return C.Success
	}
	return C.Closed
}

//export SetOnWebSocketMessageCallback
func SetOnWebSocketMessageCallback(callback C.MessageCallback) {
	defer SafeWrapper()
	if websocketClient != nil {
		websocketClient.OnMessage = func(msg string) {
			data, err := utils.GetJsonObject([]byte(msg))
			if err == nil && data["data"] != nil {
				body := data["data"].(map[string]interface{})
				action := data["action"].(string)
				switch action {
				case "ice": //作为ice
					if body["type"] != nil && body["sdp"] != nil && body["type"].(string) == "offer" { //仅当作为ice服务，接收offer时触发
						result := utils.JsonObject{}
						//sdpBody := utils.JsonObject{}
						result["success"] = "true"
						result["action"] = data["action"].(string)
						result["type"] = "response"
						sessionId := ""
						if body["session_id"] != nil {
							sessionId = body["session_id"].(string)
							result["session_id"] = sessionId
						}
						if serverCtx != nil && !serverCtx.IsClosed() && len(serverCtx.IceLocalInfo) > 0 {
							result["data"] = serverCtx.IceLocalInfo
							re, e := utils.ToJsonString(result)
							if len(re) > 0 && e == nil {
								slog.Debug("发送本机信令数据给客户端", slog.String("data", re))
								_ = websocketClient.Send(re)
							}
							conn, _ := serverCtx.PunchHole(body["sdp"].(string), 10*time.Second, true)
							serverCtx.NetConn = conn
							go func() {
								serverCtx.StartListenWithConn(func(sock *network.Socket) {
									slog.Debug("客户端断开连接：", slog.String("id", sock.Id))
								}, nil, false)
							}()
						} else {
							slog.Warn("接入ice时，因条件不满足而中断！")
						}
					} else if callback != nil {
						C.callMessageCallback(callback, C.CString(msg))
					}
					break
				default:
					if callback != nil {
						C.callMessageCallback(callback, C.CString(msg))
					}
					break
				}
			} else if callback != nil {
				C.callMessageCallback(callback, C.CString(msg))
			}
		}
	}
}

//export SetOnWebSocketConnectedCallback
func SetOnWebSocketConnectedCallback(callback C.MessageCallback) {
	defer SafeWrapper()
	if websocketClient != nil {
		websocketClient.OnConnected = func(msg string) {
			if callback != nil {
				C.callMessageCallback(callback, C.CString(msg))
			}
		}
	}
}

//export SetOnWebSocketDisconnectedCallback
func SetOnWebSocketDisconnectedCallback(callback C.MessageCallback) {
	defer SafeWrapper()
	if websocketClient != nil {
		websocketClient.OnDisconnected = func(msg string) {
			if callback != nil {
				C.callMessageCallback(callback, C.CString(msg))
			}
		}
	}
}

//endregion

// region http相关

//export UpdateVersion
func UpdateVersion(url, savePath *C.char, callback C.MessageCallback) {
	version.UpdateVersion(C.GoString(url), C.GoString(savePath), func(msg string) {
		if callback != nil {
			C.callMessageCallback(callback, C.CString(msg))
		}
	})
}

//export DownloadNewVersion
func DownloadNewVersion(url, savePath *C.char, callback C.MessageCallback) {
	go version.DownloadNewVersion(C.GoString(url), C.GoString(savePath), func(msg string) {
		if callback != nil {
			C.callMessageCallback(callback, C.CString(msg))
		}
	})
}

//export Download
func Download(url, filename *C.char) C.int {
	success := version.Download(C.GoString(url), C.GoString(filename))
	if success {
		return C.True
	}
	return C.False
}

//export HttpGet
func HttpGet(url, token *C.char, callback C.MessageCallback) {
	data, err := network.HttpRequest(C.GoString(url), http.MethodGet, C.GoString(token), nil)
	if callback != nil {
		if err != nil {
			C.callMessageCallback(callback, C.CString(err.Error()))
		} else {
			C.callMessageCallback(callback, C.CString(string(data)))
		}
	}
}

//export HttpPost
func HttpPost(url, body, token *C.char, callback C.MessageCallback) {
	requestData := bytes.NewBufferString(C.GoString(body))
	data, err := network.HttpRequest(C.GoString(url), http.MethodPost, C.GoString(token), requestData)
	if callback != nil {
		if err != nil {
			C.callMessageCallback(callback, C.CString(err.Error()))
		} else {
			C.callMessageCallback(callback, C.CString(string(data)))
		}
	}
}

//endregion
