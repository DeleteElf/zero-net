package network

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"github.com/DeleteElf/zero-net/framework"
	"github.com/DeleteElf/zero-net/framework/utils"
	"github.com/quic-go/quic-go"
	"io"
	"log/slog"
	"sync"
	"time"
)

type StreamChannelOperating interface {
	CreateChannels()
	HandleChannelStream(channelId int, stream *quic.Stream)
	Send(channelId int, data []byte) (bool, error)
}

type DataStream struct {
	ClientId  string
	ChannelId int
	Ssrc      uint8
	Offset    int
	Size      int
	Level     FecLevel
	Reader    io.Reader
	Index     int
}

type MessageChannelCallbackFunc func(string, int)
type FrameLostFunc func(uint8, uint32, uint32)

type StreamChannel struct {
	//Channel       chan StreamChannelData
	//Buffer        *StreamChannelData
	DataCache         chan []byte
	dataCacheOnce     sync.Once
	DataStreamChannel chan DataStream
	BufferStream      *DataStream

	ClientId  string
	ChannelId int
	Cancel    context.CancelFunc
	Done      bool

	Stream           *quic.Stream
	Level            FecLevel
	Depacketizers    map[uint8]*Depacketizer
	depacketizerLock sync.Mutex // 新增
	Packetizers      map[uint8]*Packetizer
	packetizerLock   sync.Mutex // 新增
	//lockFecGroups    sync.Mutex

	OnConnect    MessageChannelCallbackFunc
	OnDisconnect MessageChannelCallbackFunc
	OnFrameLost  FrameLostFunc
	framework.CloseableObject
}

// NewStreamChannel 创新数据通道，并确定传输类型
//
//	-param id:数据通道的编号
//	-param index:数据通道的索引
//	-param c:数据通道的配置
//
// return:通道实例
func NewStreamChannel(id string, index int) *StreamChannel {
	slog.Debug("正在创建通道", slog.String("id", id), slog.Int("ChannelId", index))
	//cacheCount := 2
	//if index >= 2 {
	//	cacheCount = 60
	//}
	sc := &StreamChannel{
		//Channel:       make(chan StreamChannelData, 200),
		DataStreamChannel: make(chan DataStream, 32),
		ClientId:          id,
		ChannelId:         index,
		Depacketizers:     make(map[uint8]*Depacketizer), //初始化空的解包器
		Packetizers:       make(map[uint8]*Packetizer),   //初始化空的打包器
		CloseableObject: framework.CloseableObject{
			Closed: false,
		},
	}
	sc.DataCache = make(chan []byte, 1024)    //创建一个带缓冲的数据缓存通道
	sc.Depacketizers[0] = NewDepacketizer(sc) //初始化一个解包器
	sc.Packetizers[0] = NewPacketizer()       //初始化一个打包器
	sc.SetOnCloseHandler(sc)
	return sc
}

func (sc *StreamChannel) OnClosing() bool {
	if sc.Cancel != nil {
		sc.Cancel()
	}
	sc.Cancel = nil
	// 关闭 DataCache，让 HandleDataCache 退出
	sc.dataCacheOnce.Do(func() { //保证只关闭一次
		close(sc.DataCache)
	})
	if sc.Stream != nil {
		sc.Stream.CancelRead(0)
		_ = sc.Stream.Close()
		sc.Stream.CancelWrite(0)
		sc.Stream = nil
	}
	count := 100
	for i := 0; i < count; i++ {
		if !sc.Done {
			time.Sleep(time.Millisecond)
			continue
		}
		break
	}
	return true
}

func (sc *StreamChannel) OnClosed() error {
	slog.Debug("检测到通道已经退出！", slog.String("id", sc.ClientId), slog.Int("通道", sc.ChannelId))
	//sc.Buffer = nil
	sc.BufferStream = nil
	return nil
}

// HandleStreamData 从通道接收流的数据
func (sc *StreamChannel) HandleStreamData(stream *quic.Stream) {
	sc.Stream = stream
	_, sc.Cancel = context.WithCancel(sc.Stream.Context())
	defer func() {
		if !sc.Done && sc.DataStreamChannel != nil {
			close(sc.DataStreamChannel)
			sc.DataStreamChannel = nil
		}
		sc.Done = true
		if sc.OnDisconnect != nil {
			sc.OnDisconnect(sc.ClientId, sc.ChannelId)
		}
	}()
	slog.Debug("完成流与通道的对接，开始读取通道数据", slog.Int("channel", sc.ChannelId))
	if sc.OnConnect != nil {
		sc.OnConnect(sc.ClientId, sc.ChannelId)
	}
	for {
		if sc.IsClosed() {
			return
		}
		buf, err := utils.ReadStreamByHeaderUShort(sc.Stream)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) { //如果是读取超时，我们就继续即可
				continue
			} else if err != io.EOF {
				//信息太频繁，不用一直提示
				//slog.Error("通道读取失败！", slog.Int("ChannelId", sc.ChannelId), slog.Any("err", err))
			} else {
				//slog.Error("通道流已经结束！", slog.Int("ChannelId", sc.ChannelId))
			}
			return
		}
		if sc.IsClosed() {
			return
		}
		size := len(buf)
		if size == 0 { //读取到0长度的数据包，我们认为是断开连接了
			return
		}
		if sc == nil {
			return
		}
		sc.handleStreamReaderToChannel(bytes.NewBuffer(buf), size)
	}
}

func (sc *StreamChannel) ReceiveDataToStreamReader() bool {
	if sc.BufferStream == nil {
		stream, ok := <-sc.DataStreamChannel
		if !ok {
			slog.Warn("通道已经关闭！", slog.Any("ChannelId", sc.ChannelId))
			return ok
		}
		sc.BufferStream = &stream
	}
	return true
}

func (sc *StreamChannel) Send(data []byte) (bool, error) {
	if sc.IsClosed() {
		return false, nil
	}
	if sc.Stream == nil {
		return false, nil
	}
	err := utils.WriteStreamByHeaderUShort(sc.Stream, data)
	return err == nil, err
}

func (sc *StreamChannel) notifyFrameLost(ssrc uint8, frameIndex uint32, speculative bool) {
	//todo:notifyFrameLost(trackIndex,queue->currentFrameNumber, true);
	sc.depacketizerLock.Lock()
	depacketizer := sc.Depacketizers[ssrc]
	sc.depacketizerLock.Unlock()
	if !depacketizer.WaitingForIdrFrame {
		depacketizer.WaitingForIdrFrame = true
		message := "发送针对不可恢复帧的RFI请求"
		if speculative {
			message = "针对预测的帧丢失发送推测性信息请求（RFI）"
		}
		slog.Debug(message, slog.Any("ssrc", ssrc), slog.Any("frameIndex", frameIndex))
		startFrameIndex := depacketizer.CurrentFrameIndex
		if sc.OnFrameLost != nil { //方案1：回调
			sc.OnFrameLost(ssrc, startFrameIndex, frameIndex)
		} else { //方案2：自己发
			sc.connectionDetectedFrameLoss(ssrc, startFrameIndex, frameIndex)
		}
	}
}

func (sc *StreamChannel) connectionDetectedFrameLoss(ssrc uint8, start, end uint32) {
	sc.requestRfiFrame(ssrc, start, end)
}

// 用来通知主机，已经完成的帧，当我们接收到一个帧时，更新当前帧的编号，如果该帧是LTR（丢失传输请求），则发送ACK（确认）控制消息
func (sc *StreamChannel) connectionReceivedCompleteFrame(ssrc uint8, start uint32, frameIsLTR bool) {
	//setLastGoodFrame(trackIndex,frameIndex);
	if frameIsLTR { //LTR_ACK 告诉主机，此帧可以参考
		//todo:这个暂时先有上层逻辑显示,存在lbq的逻辑
		data := make([]byte, 15)                        //如果加上头 应该是15
		binary.LittleEndian.PutUint16(data[0:], 0x0350) //SS_LTR_FRAME_ACK_PTYPE
		binary.LittleEndian.PutUint32(data[2:], uint32(ssrc))
		binary.LittleEndian.PutUint32(data[6:], start)
		//binary.LittleEndian.PutUint32(data[10:], 0)
		//data[14] = 0x00 //Rfi
		_, _ = sc.Send(data)
		slog.Debug("发送LTR_ACK", slog.Any("ssrc", ssrc), slog.Any("startFrameIndex", start))
	}
}

// 请求rfi参考帧
func (sc *StreamChannel) requestRfiFrame(ssrc uint8, start, end uint32) {
	if !utils.IsBefore32(end, start) { //start<=end
		data := make([]byte, 26)
		binary.LittleEndian.PutUint16(data[0:], 0x0301) //IDX_INVALIDATE_REF_FRAMES
		if start < 0x20 {
			binary.LittleEndian.PutUint32(data[2:], 0)
			binary.LittleEndian.PutUint32(data[10:], start)
		} else {
			binary.LittleEndian.PutUint32(data[2:], start)
			binary.LittleEndian.PutUint32(data[10:], end)
		}
		binary.LittleEndian.PutUint32(data[18:], uint32(ssrc))
		_, _ = sc.Send(data)
		slog.Debug("发送Rfi帧申请成功", slog.Any("ssrc", ssrc), slog.Any("startFrameIndex", start), slog.Any("endFrameIndex", end))
	} else {
		slog.Debug("发送Rfi帧申请失败，start大于end", slog.Any("ssrc", ssrc), slog.Any("startFrameIndex", start), slog.Any("endFrameIndex", end))
	}
}

// 请求关键帧
func (sc *StreamChannel) requestIdrFrame(ssrc uint8) {
	sc.depacketizerLock.Lock()
	depacketizer := sc.Depacketizers[ssrc]
	sc.depacketizerLock.Unlock()
	depacketizer.WaitingForIdrFrame = true //标记成等待关键帧
	data := make([]byte, 4)
	binary.LittleEndian.PutUint16(data[0:], 0x0302)       //报头 IDX_REQUEST_IDR_FRAME
	binary.LittleEndian.PutUint16(data[2:], uint16(ssrc)) //start
	_, _ = sc.Send(data)
	slog.Debug("发送Idr 关键帧请求", slog.Any("ssrc", ssrc))
}

// handleStreamReaderToChannel 从quic的标准数据流接收数据
func (sc *StreamChannel) handleStreamReaderToChannel(r io.Reader, size int) {
	sc.handleReaderToChannel(0, r, size)
}
func (sc *StreamChannel) handleReaderToChannel(ssrc uint8, r io.Reader, size int) {
	if sc.DataStreamChannel != nil {
		defer func() {
			if r := recover(); r != nil {
				slog.Warn("向已关闭的 DataStreamChannel 发送被忽略", slog.Any("panic", r))
			}
		}()
		// 可靠流：阻塞等待，不丢数据
		sc.DataStreamChannel <- DataStream{
			ClientId:  sc.ClientId,
			ChannelId: sc.ChannelId,
			Offset:    0,
			Size:      size,
			Ssrc:      ssrc,
			Level:     sc.Level,
			Reader:    r,
		}
	}
}

func (sc *StreamChannel) HandleDataCache() {
	for data := range sc.DataCache {
		sc.GetFecDecodeInfo(data)
	}
}

func (sc *StreamChannel) GetFecDecodeInfo(data []byte) *FecPacket {
	size := len(data)
	if size <= RtpHeaderLength {
		slog.Debug("收到无效的 Datagram：长度小于等于 12 字节", slog.Int("len", size), slog.Any("data", data))
		return nil
	}
	packet := &FecPacket{}
	packet.Header.BlockCount = 1 //大部分都是1个分块
	packet.Header.Header = data[0]
	packet.Header.Type = data[1]
	switch data[0] {
	case RtpHeader:
		if data[1] == AudioHeader || data[1] == AudioDynamicHeader { //音频数据包
			//因为仅仅使用rtp packet来包装发送的数据，因此很多内容都是属于约定写死的内容
			//音频数据较小，不需要分块，且没有关键帧
			packet.Header.ChannelId = 1
			packet.Header.DataShards = 4
			packet.Header.ParityShards = 2
			packet.Header.SequenceNumber = binary.BigEndian.Uint16(data[2:])
			if data[1] == AudioDynamicHeader {
				if size <= AudioHeaderLength {
					slog.Debug("音频数据包大小错误", slog.Int("len", size), slog.Any("data", data))
					return nil
				}

				packet.Header.HeaderSize = AudioHeaderLength
				fecShardIndex := data[12]
				packet.Header.ShardIdx = fecShardIndex + packet.Header.DataShards
				packet.Header.GroupIdx = uint8(uint64(packet.Header.SequenceNumber-uint16(fecShardIndex)-1)/uint64(packet.Header.DataShards)) + 1
			} else {
				packet.Header.HeaderSize = RtpHeaderLength
				packet.Header.ShardIdx = uint8(packet.Header.SequenceNumber % uint16(packet.Header.DataShards))
				packet.Header.GroupIdx = uint8(uint64(packet.Header.SequenceNumber)/uint64(packet.Header.DataShards)) + 1
			}
			packet.HeaderRaw = data[:packet.Header.HeaderSize]
			packet.Header.Length = uint16(size - int(packet.Header.HeaderSize))
			packet.Header.Timestamp = binary.BigEndian.Uint32(data[4:])
			packet.Header.Ssrc = uint8(binary.BigEndian.Uint32(data[8:]))
			packet.Header.FrameIndex = uint32(packet.Header.SequenceNumber)
			packet.Payload = data
			packet.Header.Total = uint32(packet.Header.Length) * uint32(packet.Header.DataShards)
		} else {
			slog.Debug("未支持的rtp 音频数据包")
			return nil
		}
	case VideoHeader:
		if size <= VideoHeaderLength {
			slog.Debug("收到无效的video rtp数据包", slog.Int("len", size), slog.Any("data", data))
			return nil
		}
		if packet.Header.Type != 0 {
			slog.Debug("未支持的rtp 视频数据包")
			return nil
		}
		packet.HeaderRaw = data[:VideoHeaderLength]
		fecInfo := binary.LittleEndian.Uint32(data[28:])
		packet.Header.ChannelId = uint8(fecInfo & 0xF)                // channelId: 占 4 位
		packet.Header.Ssrc = uint8(binary.BigEndian.Uint32(data[8:])) //读取通道数据
		if packet.Header.Ssrc > 1 {                                   //暂时不支持更大的
			slog.Debug("无效的ssrc", slog.Any("ssrc", packet.Header.Ssrc))
			return nil
		}
		packet.Header.SequenceNumber = binary.BigEndian.Uint16(data[2:])
		packet.Header.Timestamp = binary.BigEndian.Uint32(data[4:])
		packet.Header.GroupIdx = data[16] //  uint64(binary.BigEndian.Uint32(data[16:]))
		packet.Header.FrameIndex = binary.LittleEndian.Uint32(data[20:])
		//if packet.Header.FrameIndex < 10 {
		//	slog.Debug("打印前10个frameIndex", slog.Any("frameIndex", packet.Header.FrameIndex))
		//}
		//(blockIndex << 4) | ((fec_blocks_needed - 1) << 6);
		packet.Header.BlockCount = (data[27] >> 6) + 1
		packet.Header.BlockIdx = data[27] >> 4 & 0x3
		fecPercentage := uint8((fecInfo >> 4) & 0x7F)
		packet.Header.ShardIdx = uint8((fecInfo >> 12) & 0xFF)
		packet.Header.DataShards = uint8((fecInfo >> 22) & 0xFF)
		packet.Header.ParityShards = uint8(utils.Ceil(uint64(packet.Header.DataShards)*uint64(fecPercentage), 100))
		packet.Header.HeaderSize = VideoHeaderLength
		packet.Payload = data
		packet.Header.Length = uint16(size - int(packet.Header.HeaderSize))
		packet.Header.Total = binary.BigEndian.Uint32(data[12:]) //新版本从服务端的数据包即可获取总长度，fec重组后，可以精准处理
		packet.Header.Idr = uint8(fecInfo >> 11 & 0x1)           //idr 1 位
	case CustomFecHeader:
		if size <= FecPacketHeaderLength {
			slog.Debug("收到无效的fec数据包", slog.Int("len", size), slog.Any("data", data))
			return nil
		}
		if packet.Header.Type != CustomMessageType {
			slog.Debug("收到无效的Datagram！", slog.Any("ChannelId", packet.Header.ChannelId),
				slog.Any("头信息", packet.Header.Header), slog.Any("消息类型", packet.Header.Type))
			return nil
		}
		packet.HeaderRaw = data[:FecPacketHeaderLength]

		packet.Header.ChannelId = data[2]
		packet.Header.Ssrc = data[3]
		packet.Header.FrameIndex = binary.BigEndian.Uint32(data[4:])
		packet.Header.SequenceNumber = binary.BigEndian.Uint16(data[8:])
		packet.Header.Idr = data[10]
		packet.Header.BlockIdx = data[11]
		packet.Header.GroupIdx = data[12]
		packet.Header.ShardIdx = data[13]
		packet.Header.DataShards = data[14]
		packet.Header.ParityShards = data[15]
		packet.Header.Timestamp = binary.BigEndian.Uint32(data[16:])
		packet.Header.Total = binary.BigEndian.Uint32(data[20:])
		packet.Header.Length = binary.BigEndian.Uint16(data[14:])
		packet.Payload = data
		packet.Header.BlockCount = data[26]
		packet.Header.HeaderSize = data[27]

	default:
		slog.Debug("未知数据包，丢弃", slog.Any("data", packet.Payload))
		return nil
	}
	//校验数据，数据长度大于整个数据包长度，校验不通过
	//数据长度+头长度 不等于数据包长度，校验不通过，这个只有自定义的fec数据包支持
	if size <= int(packet.Header.Length) || int(packet.Header.Length)+int(packet.Header.HeaderSize) != size {
		slog.Debug("数据长度不一致，丢弃！", slog.Any("channel", packet.Header.ChannelId),
			slog.Any("ssrc", packet.Header.Ssrc),
			slog.Any("groupId", packet.Header.GroupIdx),
			slog.Any("shardIndex", packet.Header.ShardIdx),
			slog.Any("targetLength", packet.Header.Length),
			slog.Int("shardDataLength", len(packet.Payload[packet.Header.HeaderSize:])))
		return nil
	}
	sc.depacketizerLock.Lock()
	//检查解包器是否存在
	depacketizer, exists := sc.Depacketizers[packet.Header.Ssrc]
	if !exists {
		depacketizer = NewDepacketizer(sc) //实时创建第2个ssrc之后的解包器
		sc.Depacketizers[packet.Header.Ssrc] = depacketizer
	}
	sc.depacketizerLock.Unlock()
	//检查是否是否需要丢弃
	if utils.IsBefore8(packet.Header.GroupIdx, depacketizer.CurrentGroupId) { //已经解包成功的Id就不要了
		//slog.Debug("收到更早的数据分组数据，丢弃", slog.Any("channel", packet.Header.ChannelId),
		//	slog.Any("currentGroupIndex", depacketizer.CurrentGroupId),
		//	slog.Any("packetGroupIndex", packet.Header.GroupIdx))
		return nil
	}
	if packet.Payload[0] == VideoHeader && packet.Header.Idr == 1 { //如果是 关键帧，则移动当前数据到本帧，并丢弃前面的数据,执行追帧
		if depacketizer.WaitingForIdrFrame && packet.Header.BlockIdx == 0 {
			slog.Debug("收到关键帧，正在执行追帧！", slog.Any("ssrc", packet.Header.Ssrc), slog.Any("目标帧", packet.Header.FrameIndex))
			depacketizer.WaitingForIdrFrame = false
		}
		depacketizer.JumpToNextPacket(packet)
	}
	if packet.Payload == nil || len(packet.Payload) < 70 {
		slog.Debug("数据长度错误，判定网络掉包，数据损坏，丢弃", slog.Any("data", packet.Payload))
		return nil
	}
	isValid := packet.Payload[0] == RtpHeader || packet.Payload[0] == VideoHeader || packet.Payload[0] == CustomFecHeader
	if isValid { //合法的数据包才加入
		depacketizer.RtpAddPacket(packet) //加入到对应的解包器中
		return packet
	}
	return nil
}
