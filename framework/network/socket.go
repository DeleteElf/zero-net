package network

import (
	"context"
	"encoding/binary"
	"errors"
	"github.com/DeleteElf/zero-net/framework"
	"github.com/DeleteElf/zero-net/framework/utils"
	"github.com/quic-go/quic-go"
	"log/slog"
	"net"
	"sync"
	"syscall"
	"time"
)

// MessageCallbackFunc 消息事件回调
type MessageCallbackFunc func(string)

// SocketCallbackFunc socket事件回调
type SocketCallbackFunc func(*Socket)

func NewUdpSocketClient() (*net.UDPConn, error) {
	conn, err := net.ListenUDP(STREAM_NETWORK_UDP, &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return nil, err
	}
	err = conn.SetReadBuffer(DefaultBufferSize)
	if err != nil {
		return nil, err
	}
	err = conn.SetWriteBuffer(DefaultBufferSize)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func NewUdpSocketServer(addr string) (net.PacketConn, error) {
	config := net.ListenConfig{
		Control: func(network, address string, c syscall.RawConn) error {
			return c.Control(func(fd uintptr) { utils.SetSocketReuse(fd) })
		},
	}
	config.SetMultipathTCP(false)
	conn, err := config.ListenPacket(context.Background(), STREAM_NETWORK_UDP, addr)
	if err != nil {
		return nil, err
	}
	slog.Debug("udp服务端口已开启", slog.Any("addr", conn.LocalAddr().String()))
	if udpConn, ok := conn.(*net.UDPConn); ok {
		err = udpConn.SetReadBuffer(DefaultBufferSize)
		if err != nil {
			return nil, err
		}
		err = udpConn.SetWriteBuffer(DefaultBufferSize)
		if err != nil {
			return nil, err
		}
	}
	return conn, nil
}

// Socket 流基础对象
type Socket struct {
	Id             string
	StreamChannels []*StreamChannel
	ChannelCount   int
	MtuPacketSize  uint16
	Context        context.Context
	OnDisconnect   SocketCallbackFunc
	Conn           *quic.Conn
	framework.CloseableObject
	StreamChannelOperating
	channelEditLock       sync.Mutex
	sleepSendLock         sync.Mutex
	StreamConfigs         []StreamConfig
	PacketPool            *sync.Pool
	FecLimitPacketSize    int
	FecMinRequiredPackets uint8
	LastSendTime          time.Time
}

func NewSocket(id string, channelCount int, packetSize uint16, onDisconnect SocketCallbackFunc) *Socket {
	sock := &Socket{
		Id:            id,
		ChannelCount:  channelCount,
		MtuPacketSize: packetSize,
		Context:       context.Background(),
	}
	sock.Closed = false
	sock.SetOnCloseHandler(sock)
	sock.FecLimitPacketSize = FecLimitPacketSize
	sock.OnDisconnect = onDisconnect
	return sock
}
func (s *Socket) CloseChannel(channelIndex int) bool {
	s.channelEditLock.Lock()
	defer s.channelEditLock.Unlock()
	if len(s.StreamChannels) > channelIndex && s.StreamChannels[channelIndex] != nil {
		_ = s.StreamChannels[channelIndex].Close()
		s.StreamChannels[channelIndex] = nil
		return true
	}
	return false
}

func (s *Socket) OnClosing() bool {
	s.channelEditLock.Lock()
	defer s.channelEditLock.Unlock()
	for i := 0; i < len(s.StreamChannels); i++ {
		if s.StreamChannels[i] != nil {
			_ = s.StreamChannels[i].Close()
			s.StreamChannels[i] = nil
		}
	}
	s.ChannelCount = 0
	s.StreamChannels = make([]*StreamChannel, 0) //清空切片
	if s.Conn != nil {
		_ = s.Conn.CloseWithError(0, "close")
	}
	return true
}

func (s *Socket) OnClosed() error {
	slog.Debug("socket 已经退出！", slog.String("id", s.Id))
	if s.OnDisconnect != nil {
		s.OnDisconnect(s)
	}
	return nil
}

// CreateChannels 创建通道
func (s *Socket) CreateChannels() {
	if s.StreamConfigs == nil {
		slog.Error("请先设置每个流的配置！")
		return
	}
	s.channelEditLock.Lock()
	defer s.channelEditLock.Unlock()
	s.StreamChannels = make([]*StreamChannel, s.ChannelCount) //创建通道列表切片
	for i := 0; i < s.ChannelCount; i++ {
		s.StreamChannels[i] = NewStreamChannel(s.Id, i) //make(chan StreamChannelData, 3) //创建通道实例
		s.StreamChannels[i].OnDisconnect = func(id string, index int) {
			if !s.IsClosed() {
				s.channelEditLock.Lock()
				if index < len(s.StreamChannels) && s.StreamChannels[index] != nil {
					_ = s.StreamChannels[index].Close()
					s.StreamChannels[index] = nil
				}
				s.channelEditLock.Unlock()
				if s.OnDisconnect != nil {
					finded := false
					for _, channel := range s.StreamChannels {
						if channel != nil && !channel.IsClosed() {
							finded = true
							break
						}
					}
					if !finded {
						slog.Debug("socket的通道已全部断开连接！")
						_ = s.Close()
					}
				}
			}
		}
		go s.StreamChannels[i].HandleDataCache() //执行来自udp的数据缓存
	}
}

// HandleChannelStream 从通道接收流的数据
func (s *Socket) HandleChannelStream(channelId int, stream *quic.Stream) {
	channel := s.GetChannel(channelId)
	if channel != nil {
		channel.HandleStreamData(stream)
	}
}

//func (s *Socket) ReceiveDataToBuffer(channelId int) (bool, error) {
//	if len(s.StreamChannels) == 0 {
//		return false, errors.New("当前socket的通道数为0！")
//	}
//	if channelId >= s.ChannelCount {
//		return false, errors.New("超过通道允许范围！")
//	}
//	if s.StreamChannels[channelId] != nil {
//		return s.StreamChannels[channelId].ReceiveDataToBuffer(), nil
//	}
//	return false, errors.New("通道未初始化！")
//}

func (s *Socket) ReceiveDataToStreamReader(channelId int) (bool, error) {
	if len(s.StreamChannels) == 0 {
		return false, errors.New("当前socket的通道数为0！")
	}
	channel := s.GetChannel(channelId)
	if channel != nil {
		return channel.ReceiveDataToStreamReader(), nil
	}
	return false, errors.New("通道未初始化！")
}

func (s *Socket) Send(channelId int, data []byte) (bool, error) {
	if s.IsClosed() {
		return false, errors.New("socket is closed")
	}
	if len(s.StreamChannels) == 0 {
		return false, errors.New("通道未初始化！")
	}
	channel := s.GetChannel(channelId)
	if channel != nil {
		config := s.StreamConfigs[channelId]
		if config.FecEnableLevel != FecDisabled && len(data) > s.FecLimitPacketSize {
			return s.SendFecDatagram(channelId, data)
		}
		return channel.Send(data)
	}
	return false, nil
}

func (s *Socket) Ping(channelId int) (bool, error) {
	if s.IsClosed() {
		return false, nil
	}
	channel := s.GetChannel(channelId)
	if channel == nil {
		return false, nil
	}
	ping := map[string]interface{}{
		"action": "ping",
		"from":   "host",
	}
	data, _ := utils.ToJsonByte(ping)
	return channel.Send(data)
}

func (s *Socket) CreatePacketPool(mtuSize uint16) *sync.Pool {
	return &sync.Pool{
		New: func() any {
			// 预分配大于 MTU 的固定内存，避免反复分配
			b := make([]byte, mtuSize)
			return &b
		},
	}
}

func (s *Socket) HandleChannelStreamDatagram() {
	ctx, cancel := context.WithCancel(s.Context)
	defer cancel()
	slog.Info("开始接收 FEC Datagram 数据流...")
	isFirst := true
	for {
		if s.IsClosed() {
			return
		}
		rawBuffer, err := s.Conn.ReceiveDatagram(ctx)
		if err != nil {
			// 如果是连接关闭或 Context 取消，优雅退出循环，防止 CPU 100% 爆满
			if errors.Is(err, context.Canceled) || s.IsClosed() {
				slog.Info("Datagram 接收协程正常退出")
				return
			}
			slog.Error("接收 Datagram 发生错误，退出循环", slog.Any("err", err))
			return
		}
		if isFirst {
			slog.Debug("收到首个Datagram数据包！")
			isFirst = false
		}
		if s.IsClosed() {
			return
		}
		data := make([]byte, len(rawBuffer))
		copy(data, rawBuffer) //深拷贝数据（Copy）
		s.switchChannel(data)
	}
}

func (s *Socket) GetChannel(channelId int) *StreamChannel {
	s.channelEditLock.Lock()
	defer s.channelEditLock.Unlock()
	if channelId >= 0 && channelId < len(s.StreamChannels) {
		return s.StreamChannels[channelId]
	}
	return nil
}

func (s *Socket) switchChannel(data []byte) {
	channelId := -1
	size := len(data)
	if size <= RtpHeaderLength {
		slog.Debug("收到无效的 Datagram：长度小于等于 12 字节", slog.Int("len", size), slog.Any("data", data))
		return
	}
	switch data[0] {
	case RtpHeader:
		if data[1] == AudioHeader || data[1] == AudioDynamicHeader { //音频数据包
			channelId = 1
		} else {
			slog.Debug("未支持的rtp 音频数据包")
			return
		}
	case VideoHeader:
		if size <= VideoHeaderLength {
			slog.Debug("收到无效的video rtp数据包", slog.Int("len", size), slog.Any("data", data))
			return
		}
		if data[1] != 0 {
			slog.Debug("未支持的rtp 视频数据包")
			return
		}
		fecInfo := binary.LittleEndian.Uint32(data[28:])
		channelId = int(uint8(fecInfo & 0xF)) // channelId: 占 4 位
	case CustomFecHeader:
		if size <= FecPacketHeaderLength {
			slog.Debug("收到无效的fec数据包", slog.Int("len", size), slog.Any("data", data))
			return
		}
		channelId = int(data[2])
		if data[1] != CustomMessageType {
			slog.Debug("收到无效的Datagram！", slog.Any("channelId", channelId),
				slog.Any("头信息", data[0]), slog.Any("消息类型", data[1]))
			return
		}
	default:
		slog.Debug("未知数据包，丢弃", slog.Any("data", data))
		return
	}
	sc := s.GetChannel(channelId)
	if sc != nil {
		defer func() { // 安全发送：满了丢弃，关了不 panic
			if r := recover(); r != nil {
				slog.Warn("向已关闭的 DataCache 发送被忽略", slog.Any("panic", r))
			}
		}()
		select {
		case sc.DataCache <- data:
		default:
			slog.Warn("FEC 队列满，丢包", slog.Any("channel", channelId))
		}
	}
}

func (s *Socket) InitFecParam(channelId int) error {
	channel := s.GetChannel(channelId)
	if channel == nil {
		return nil
	}
	config := &s.StreamConfigs[channelId]
	if config.FecEnableLevel != FecDisabled {
		if config.Type == Audio { //音频大约一个数据包是640大小，我们直接塞进一个里面
			total := config.DataShards + config.ParityShards
			packetizer := channel.Packetizers[0]
			packetizer.SharedShards = make([][]byte, total)
			packetizer.ParityShards = make([][]byte, config.ParityShards)
			for i := uint8(0); i < config.ParityShards; i++ {
				packetizer.ParityShards[i] = make([]byte, config.FecPacketSize)
			}
			slog.Debug("音频奇偶校验缓存已经分配！")
			//这里需要注意，分组从1开始，音频并没有实际使用frameIndex，给个随意数字即可
			channel.Depacketizers[0].JumpToNextGroup(40, 40) //音频前40个可能会比屏幕更早出来，我们直接跳过，丢弃
		}
	}
	channel.Level = config.FecEnableLevel //传递控制级别进入
	return nil
}

func (s *Socket) UpdateFecParam(channelId int, dataShards, parityShards uint8) error {
	if s.StreamConfigs[channelId].FecEnableLevel != FecDisabled && dataShards > 0 && parityShards > 0 {
		s.StreamConfigs[channelId].DataShards = dataShards
		s.StreamConfigs[channelId].ParityShards = parityShards
		return nil
	}
	return nil
}

func (s *Socket) SafeWaitMillisecond(timeout time.Duration) {
	s.sleepSendLock.Lock()
	waitUntil := s.LastSendTime.Add(timeout)
	s.LastSendTime = time.Now()
	s.sleepSendLock.Unlock()
	// 锁外等待，不阻塞其他通道
	if d := time.Until(waitUntil); d > 0 {
		time.Sleep(d)
	}
}

func (s *Socket) SendFecDatagram(channelId int, data []byte) (bool, error) {
	dataSize := len(data)  //通过包的长度，动态计算分片，这里总是取上整！
	if dataSize > 351900 { //计算255个分片  每个分片 1380的极限大小
		slog.Warn("发送的数据包大小超过 351900")
		return false, nil
	}
	channel := s.GetChannel(channelId)
	if channel == nil {
		return false, nil
	}
	config := &s.StreamConfigs[channelId]
	//主要执行逻辑是将数据放入分片中
	switch s.StreamConfigs[channelId].Type {
	case Audio: //音频模式特殊应用，他还不能有关键帧，如果超时丢弃了，数据包也是不要的，直接用下一个,使用的是标准的rtp数据包
		//另外，因为是一个一个发的，所以要保留其数据包头
		sequenceNumber := binary.BigEndian.Uint16(data[2:]) //取出序列号
		index := uint8(sequenceNumber % uint16(config.DataShards))
		channel.packetizerLock.Lock()
		packetizer := channel.Packetizers[0]
		channel.packetizerLock.Unlock()
		packetizer.SharedShards[index] = data[RtpHeaderLength:dataSize]
		if data[0] != RtpHeader {
			slog.Debug("发送的数据包不是合格的rtp包,audio data")
		}
		_ = s.Conn.SendDatagram(data)     //发送处理好的数据
		if index == config.DataShards-1 { //生成fec
			encoder, err := packetizer.GetFecEncoder(config.DataShards, config.ParityShards)
			if err != nil {
				return false, err
			}
			totalShards := config.DataShards + config.ParityShards
			parityShardSize := dataSize + 12
			for i := config.DataShards; i < totalShards; i++ { //补发奇偶校验包
				if packetizer.SharedShards[i] == nil || cap(packetizer.SharedShards[i]) != parityShardSize {
					packetizer.SharedShards[i] = packetizer.ParityShards[i-config.DataShards][AudioHeaderLength:parityShardSize]
				}
				clear(packetizer.SharedShards[i]) //清除数据防止脏读
			}
			err = encoder.Encode(packetizer.SharedShards) //生成fec结果
			if err != nil {
				slog.Debug("打包fec过程发生错误", slog.Int("channelId", channelId),
					slog.Any("sequenceNumber", sequenceNumber), slog.Int("length", len(packetizer.SharedShards)),
					slog.Any("DataShards", config.DataShards), slog.Any("ParityShards", config.ParityShards),
					slog.Any("err", err))
				return false, err
			}
			offset := uint16(config.DataShards - 1)
			baseSequenceNumber := sequenceNumber - offset
			baseTimestamp := binary.BigEndian.Uint32(data[4:])
			baseTimestamp = uint32(time.UnixMilli(int64(baseTimestamp)).Add(time.Duration(-offset) * AudioDataTime).UnixMilli())
			for i := uint8(0); i < config.ParityShards; i++ { //补发奇偶校验包
				packetizer.ParityShards[i][0] = data[0]
				packetizer.ParityShards[i][1] = 127
				binary.BigEndian.PutUint16(packetizer.ParityShards[i][2:], sequenceNumber+uint16(i)+1)
				copy(packetizer.ParityShards[i][4:12], data[4:12])
				packetizer.ParityShards[i][12] = i //fecShardIndex
				packetizer.ParityShards[i][13] = 97
				binary.BigEndian.PutUint16(packetizer.ParityShards[i][14:], baseSequenceNumber)
				binary.BigEndian.PutUint32(packetizer.ParityShards[i][16:], baseTimestamp)
				copy(packetizer.ParityShards[i][20:24], data[8:12])
				_ = s.Conn.SendDatagram(packetizer.ParityShards[i][:parityShardSize]) //发送处理好的数据
			}
			//slog.Debug("执行音频fec打包发送", slog.Any("ParityShards", config.ParityShards))
		}
	case Video: //支持媒体流传输的特殊协议
		length := len(data)
		blockSize := int(s.StreamConfigs[channelId].FecPacketSize)
		fecInfo := binary.LittleEndian.Uint32(data[28:32])
		fecPercentage := uint8(fecInfo >> 4 & 0x7f)
		idrData := int(fecInfo >> 11 & 0x1)
		lowSeq := binary.LittleEndian.Uint32(data[16:20]) >> 8
		ssrc := uint8(binary.BigEndian.Uint32(data[8:])) //bits.ReverseBytes32(firstPacketHeader.Rtp.Ssrc)
		channel.packetizerLock.Lock()
		packetizer, exists := channel.Packetizers[ssrc]
		if !exists {
			packetizer = NewPacketizer()
			channel.Packetizers[ssrc] = packetizer
		}
		packetizer.PacketIndex += 1
		channel.packetizerLock.Unlock()

		pad := length%blockSize != 0 //是否需要补零
		dataShards := uint8(utils.Ceil(length, blockSize))
		parityShards := uint8(utils.Ceil(int(dataShards)*int(fecPercentage), 100))

		if parityShards < s.FecMinRequiredPackets && fecPercentage != 0 {
			parityShards = s.FecMinRequiredPackets
			fecPercentage = (100 * parityShards) / dataShards //取下整
			slog.Debug("打包fec过程因fec parity shard 太少，增加fec百分比", slog.Any("百分比", fecPercentage))
		}
		//slog.Debug("fec分片结果", slog.Any("dataShards", dataShards), slog.Any("parityShards", parityShards))
		totalShards := dataShards + parityShards
		shards := make([][]byte, totalShards)
		buffer := make([][]byte, totalShards)
		if pad {
			bufPtr := s.PacketPool.Get().(*[]byte)
			defer s.PacketPool.Put(bufPtr) // 函数结束归还 Pool
			buffer[dataShards-1] = (*bufPtr)[:blockSize]
			clear(buffer[dataShards-1])
		}
		for i := 0; i < int(dataShards); i++ {
			offset := i * blockSize
			if i == int(dataShards)-1 && pad { //如果是最后一个，并且需要pad时，我们进行补零操作
				copy(buffer[i], data[offset:]) // 拷贝剩余数据，末尾自动补 0
			} else {
				buffer[i] = data[offset : offset+blockSize] //取数据切片,实现零拷贝
			}
			buffer[i][16] = packetizer.PacketIndex             //将数据藏在 剩余协议位置里
			shards[i] = buffer[i][VideoHeaderLength:blockSize] //取数据切片
			//binary.BigEndian.PutUint32(buffer[i][16:], packetIndex) //StreamPacketIndex
		}
		usedBuffers := make([]*[]byte, 0, parityShards)
		if fecPercentage != 0 {
			for i := dataShards; i < totalShards; i++ {
				bufPtr := s.PacketPool.Get().(*[]byte)
				usedBuffers = append(usedBuffers, bufPtr)
				buffer[i] = (*bufPtr)[:blockSize]
				clear(buffer[i])
				copy(buffer[i][:VideoHeaderLength], buffer[0][:VideoHeaderLength]) //拷贝头部数据
				binary.LittleEndian.PutUint32(buffer[i][28:],
					uint32(dataShards)<<22|uint32(i)<<12|uint32(idrData)<<11|uint32(fecPercentage)<<4|uint32(channelId)) //FecInfo 增加idr信息、通道信息
				binary.BigEndian.PutUint16(buffer[i][2:], uint16(lowSeq+uint32(i)))  //SequenceNumber
				binary.LittleEndian.PutUint32(buffer[i][16:], (lowSeq+uint32(i))<<8) //streamPacketIndex 这个也需要变化
				buffer[i][16] = packetizer.PacketIndex
				buffer[i][24] = 0
				buffer[i][26] = 0
				shards[i] = buffer[i][VideoHeaderLength:blockSize]
			}
			encoder, err := packetizer.GetFecEncoder(dataShards, parityShards)
			if err != nil {
				return false, err
			}
			err = encoder.Encode(shards)
			if err != nil {
				slog.Debug("打包fec过程发生错误", slog.Int("channelId", channelId),
					slog.Any("DataShards", dataShards), slog.Any("ParityShards", parityShards),
					slog.Any("err", err))
				return false, err
			}
		} else {
			slog.Debug("fec 分片百分比为0")
		}
		s.SafeWaitMillisecond(time.Millisecond)
		for index, shard := range buffer {
			if shard[0] != VideoHeader {
				slog.Debug("发送的数据包不是合格的rtp包", slog.Int("数据长度", length),
					slog.Any("DataShards", dataShards), slog.Any("ParityShards", parityShards),
					slog.Int("index", index))
			}
			_ = s.Conn.SendDatagram(shard) //发送处理好的数据
		}
		for _, bufPtr := range usedBuffers {
			if bufPtr != nil {
				s.PacketPool.Put(bufPtr)
			}
		}
	default: //数据分割模式
		channel.packetizerLock.Lock()
		packetizer, exists := channel.Packetizers[0]
		if !exists {
			packetizer = NewPacketizer()
			channel.Packetizers[0] = packetizer
		}
		channel.packetizerLock.Unlock()
		packetizer.FrameIndex += 1
		cfg := s.StreamConfigs[channelId]
		maxPayloadSize := int(cfg.FecPacketSize - FecPacketHeaderLength)
		targetDataShards := uint8(utils.Ceil(dataSize, maxPayloadSize))
		targetParityShards := utils.Ceil(targetDataShards, cfg.DataShards) * cfg.ParityShards
		totalShards := targetDataShards + targetParityShards
		if totalShards > 255 { //为了防止数据分片过大，我们进行大小的压缩
			targetParityShards = 255 - targetDataShards
		}
		encoder, err := packetizer.GetFecEncoder(targetDataShards, targetParityShards)
		if err != nil {
			return false, err
		}
		shards, err := encoder.Split(data)
		if err != nil {
			return false, err
		}
		err = encoder.Encode(shards)
		if err != nil {
			slog.Debug("打包fec过程发生错误", slog.Int("channelId", channelId),
				slog.Any("DataShards", targetDataShards), slog.Any("ParityShards", targetParityShards),
				slog.Any("err", err))
			return false, err
		}
		s.SafeWaitMillisecond(time.Millisecond)
		packetizer.GroupIndex++
		for index, shard := range shards {
			_ = s.sendFecShardDatagram(uint8(channelId), 0, 0, uint16(packetizer.FrameIndex), packetizer.FrameIndex,
				0, packetizer.GroupIndex, uint8(index), targetDataShards, targetParityShards, uint32(dataSize), shard)
		}
	}
	return true, nil
}

func (s *Socket) sendFecShardDatagramByHeader(header *FecPacketHeader, data []byte) error {
	return s.sendFecShardDatagram(header.ChannelId, header.Ssrc, header.Idr, header.SequenceNumber, header.FrameIndex,
		header.BlockIdx, header.GroupIdx, header.ShardIdx, header.DataShards, header.ParityShards, header.Total, data)
}

func (s *Socket) sendFecShardDatagram(channelId, ssrc, idr uint8, sequenceNumber uint16, frameIndex uint32,
	blockIndex, groupIndex, shardIndex, dataShards, parityShards uint8, total uint32, data []byte) error {
	//slog.Debug("使用自定义fec发送消息", slog.Any("channelId", channelId), slog.Any("ssrc", ssrc), slog.Any("sequenceNumber", sequenceNumber))
	length := len(data)
	size := FecPacketHeaderLength + length
	// 1. 从 Pool 获取一块已有的内存 (0 分配)
	bufPtr := s.PacketPool.Get().(*[]byte)
	//defer s.PacketPool.Put(bufPtr) // 函数结束归还 Pool
	buf := (*bufPtr)[:size]
	clear(buf) //清除数据
	buf[0] = CustomFecHeader
	buf[1] = CustomMessageType
	buf[2] = channelId
	buf[3] = ssrc
	binary.BigEndian.PutUint32(buf[4:], frameIndex)
	binary.BigEndian.PutUint16(buf[8:], sequenceNumber)
	buf[10] = idr
	buf[11] = blockIndex
	buf[12] = groupIndex
	buf[13] = shardIndex
	buf[14] = dataShards
	buf[15] = parityShards
	binary.BigEndian.PutUint32(buf[16:], uint32(time.Now().UnixMilli()))
	binary.BigEndian.PutUint32(buf[20:], total)
	binary.BigEndian.PutUint16(buf[24:], uint16(length))
	buf[26] = 1
	buf[27] = FecPacketHeaderLength
	copy(buf[FecPacketHeaderLength:], data)

	err := s.Conn.SendDatagram(buf[:size])
	s.PacketPool.Put(bufPtr) // 函数结束归还 Pool
	//slog.Debug("使用自定义fec发送消息成功！")
	return err
}
