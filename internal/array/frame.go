package array

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
)

// 槽位文件帧格式(每个 slot-* 文件一帧,定长):
//
//	magic(4) | version(1) | gen(8) | stripe(8) | role(1) | payloadLen(8) | crcHeader(4) | payload | crcPayload(4)
//
// 帧头自带 CRC,载荷自带 CRC。重启后无需任何外部索引,仅凭帧头即可判断:
//   - 这个物理槽位当前装的是哪一代布局的块(gen)
//   - 属于哪个条带、是数据块还是校验块
//   - 整块是否完整(CRC 不符即视为损坏/半写,可由校验重建)
const (
	frameMagic   uint32 = 0x53524131 // "SRA1"
	frameVersion byte   = 1
	headerLen           = 4 + 1 + 8 + 8 + 1 + 8 + 4
	// trailerLen 见末尾 crcPayload(4)
	trailerLen = 4
)

// Role 常量。
const (
	RoleData   byte = 'D'
	RoleParity byte = 'P'
)

var (
	// ErrChunkMissing 槽位上不存在块(从未写过/盘故障)。
	ErrChunkMissing = errors.New("chunk missing")
	// ErrChunkCorrupt 块存在但帧头或载荷 CRC 不符(半写/坏盘)。
	ErrChunkCorrupt = errors.New("chunk corrupt")
)

type frameHeader struct {
	gen        int64
	stripe     int64
	role       byte
	payloadLen int64
}

// slotPath 物理槽位路径。每块盘上,第 stripe 个条带占用编号为 stripe 的槽位
// (条带内槽位顺序仅用于布局计算,不参与物理寻址——否则校验轮换会让不同条带
// 写到同一文件互相覆盖)。
func slotPath(dir string, diskID, stripe int) string {
	return filepath.Join(dir, fmt.Sprintf("disk-%d", diskID), "chunks", fmt.Sprintf("slot-%012d", stripe))
}

func backupPath(backupDir string, gen int64, stripe int64, role byte, diskID, slot int) string {
	return filepath.Join(backupDir,
		fmt.Sprintf("g%d-s%012d-%c-d%d-slot%012d", gen, stripe, role, diskID, slot))
}

// backupJournalPath 重排备份的引用清单(重启后据此清理孤儿备份),由 journal 负责,这里只给目录。
func backupDir(root string) string { return filepath.Join(root, "backup") }

func marshalHeader(h frameHeader) []byte {
	b := make([]byte, headerLen)
	binary.LittleEndian.PutUint32(b[0:4], frameMagic)
	b[4] = frameVersion
	binary.LittleEndian.PutUint64(b[5:13], uint64(h.gen))
	binary.LittleEndian.PutUint64(b[13:21], uint64(h.stripe))
	b[21] = h.role
	binary.LittleEndian.PutUint64(b[22:30], uint64(h.payloadLen))
	crc := crc32.ChecksumIEEE(b[:30])
	binary.LittleEndian.PutUint32(b[30:34], crc)
	return b
}

func parseHeader(b []byte) (frameHeader, error) {
	if len(b) < headerLen || binary.LittleEndian.Uint32(b[0:4]) != frameMagic || b[4] != frameVersion {
		return frameHeader{}, ErrChunkCorrupt
	}
	want := binary.LittleEndian.Uint32(b[30:34])
	if crc32.ChecksumIEEE(b[:30]) != want {
		return frameHeader{}, ErrChunkCorrupt
	}
	return frameHeader{
		gen:        int64(binary.LittleEndian.Uint64(b[5:13])),
		stripe:     int64(binary.LittleEndian.Uint64(b[13:21])),
		role:       b[21],
		payloadLen: int64(binary.LittleEndian.Uint64(b[22:30])),
	}, nil
}

// writeFrameAtomic 整帧写到临时文件、fsync、rename 替换目标,保证槽位文件要么是旧整帧要么是新整帧。
// 返回载荷占用字节数(含帧头尾),用于容量统计。
func writeFrameAtomic(path string, h frameHeader, payload []byte) (int64, error) {
	if int64(len(payload)) != h.payloadLen {
		return 0, fmt.Errorf("payload length %d != header %d", len(payload), h.payloadLen)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return 0, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-frame-*")
	if err != nil {
		return 0, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // rename 成功后 Remove 只是 no-op

	buf := make([]byte, 0, headerLen+len(payload)+trailerLen)
	buf = append(buf, marshalHeader(h)...)
	buf = append(buf, payload...)
	crc := crc32.ChecksumIEEE(payload)
	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], crc)
	buf = append(buf, crcBuf[:]...)

	if _, err := tmp.Write(buf); err != nil {
		tmp.Close()
		return 0, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return 0, err
	}
	if err := tmp.Close(); err != nil {
		return 0, err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return 0, err
	}
	// rename 的落盘:同步所在目录(macOS 上对目录 fsync 同样有效)。
	if err := syncDir(filepath.Dir(path)); err != nil {
		return 0, err
	}
	return int64(len(buf)), nil
}

// readFrame 读取并校验整帧,返回帧头与载荷。
// 不存在 -> ErrChunkMissing;帧头/载荷损坏 -> ErrChunkCorrupt。
func readFrame(path string) (frameHeader, []byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return frameHeader{}, nil, ErrChunkMissing
		}
		return frameHeader{}, nil, err
	}
	if len(raw) < headerLen+trailerLen {
		return frameHeader{}, nil, ErrChunkCorrupt
	}
	h, err := parseHeader(raw[:headerLen])
	if err != nil {
		return frameHeader{}, nil, err
	}
	if int64(len(raw)) != headerLen+h.payloadLen+trailerLen {
		return h, nil, ErrChunkCorrupt
	}
	payload := raw[headerLen : headerLen+h.payloadLen]
	want := binary.LittleEndian.Uint32(raw[len(raw)-trailerLen:])
	if crc32.ChecksumIEEE(payload) != want {
		return h, nil, ErrChunkCorrupt
	}
	return h, payload, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// xorBytes 原地把 b 与 a 异或(用于校验计算/重建),长度取 min。
func xorBytes(b, a []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		b[i] ^= a[i]
	}
	return n
}
