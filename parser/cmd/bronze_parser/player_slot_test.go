package main

import (
	"bytes"
	"testing"

	dem "github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/events"
	"github.com/markus-wa/demoinfocs-golang/v5/pkg/demoinfocs/msg"
	"google.golang.org/protobuf/proto"
)

// demoBits writes the little-endian bit stream of CS2 packets and string tables.
type demoBits struct {
	data []byte
	used int
}

func (b *demoBits) bits(value uint64, count int) {
	for i := 0; i < count; i++ {
		if b.used%8 == 0 {
			b.data = append(b.data, 0)
		}
		b.data[b.used/8] |= byte((value>>i)&1) << (b.used % 8)
		b.used++
	}
}

func (b *demoBits) bytes(data []byte) {
	for _, v := range data {
		b.bits(uint64(v), 8)
	}
}

func (b *demoBits) varint(value uint64) {
	for value >= 0x80 {
		b.bits(value&0x7f|0x80, 8)
		value >>= 7
	}
	b.bits(value, 8)
}

// ubit is the 6-bit prefixed integer (values below 256).
func (b *demoBits) ubit(value uint64) {
	if value < 16 {
		b.bits(value, 6)
		return
	}
	b.bits(value&15|16, 6)
	b.bits(value>>4, 4)
}

type userinfoEntry struct {
	slot int
	name string
}

// userinfoData encodes entries in ascending slot order: the next slot is one bit, a later one a skip count.
func userinfoData(t *testing.T, entries ...userinfoEntry) []byte {
	t.Helper()
	b := &demoBits{}
	previous := -1
	for _, e := range entries {
		if e.slot == previous+1 {
			b.bits(1, 1)
		} else {
			b.bits(0, 1)
			b.varint(uint64(e.slot - previous - 2))
		}
		previous = e.slot
		b.bits(0, 1) // no key
		b.bits(1, 1) // has value
		value, err := proto.Marshal(&msg.CMsgPlayerInfo{
			Name:   proto.String(e.name),
			Xuid:   proto.Uint64(76561190000000000 + uint64(e.slot)),
			Userid: proto.Int32(int32(e.slot)),
		})
		if err != nil {
			t.Fatal(err)
		}
		b.ubit(uint64(len(value)))
		b.bytes(value)
	}
	return b.data
}

func demoWith(t *testing.T, messages map[msg.SVC_Messages]proto.Message, order ...msg.SVC_Messages) []byte {
	t.Helper()
	packet := &demoBits{}
	for _, kind := range order {
		body, err := proto.Marshal(messages[kind])
		if err != nil {
			t.Fatal(err)
		}
		packet.ubit(uint64(kind))
		packet.varint(uint64(len(body)))
		packet.bytes(body)
	}
	frame, err := proto.Marshal(&msg.CDemoPacket{Data: packet.data})
	if err != nil {
		t.Fatal(err)
	}
	out := &demoBits{}
	out.bytes([]byte("PBDEMS2\x00"))
	out.bytes(make([]byte, 8))
	out.varint(uint64(msg.EDemoCommands_DEM_Packet))
	out.varint(1)
	out.varint(uint64(len(frame)))
	out.bytes(frame)
	out.varint(uint64(msg.EDemoCommands_DEM_Stop))
	out.varint(2)
	out.varint(0)
	return out.data
}

func TestUserinfoUpdateThatSkipsSlotsReachesTheSentSlot(t *testing.T) {
	demo := demoWith(t, map[msg.SVC_Messages]proto.Message{
		msg.SVC_Messages_svc_CreateStringTable: &msg.CSVCMsg_CreateStringTable{
			Name:                 proto.String("userinfo"),
			NumEntries:           proto.Int32(2),
			UsingVarintBitcounts: proto.Bool(true),
			StringData:           userinfoData(t, userinfoEntry{0, "first"}, userinfoEntry{1, "second"}),
		},
		msg.SVC_Messages_svc_UpdateStringTable: &msg.CSVCMsg_UpdateStringTable{
			TableId:           proto.Int32(0),
			NumChangedEntries: proto.Int32(2),
			StringData:        userinfoData(t, userinfoEntry{0, "first"}, userinfoEntry{4, "fifth"}),
		},
	}, msg.SVC_Messages_svc_CreateStringTable, msg.SVC_Messages_svc_UpdateStringTable)

	parser := dem.NewParser(bytes.NewReader(demo))
	defer parser.Close()
	slots := map[string]int{}
	parser.RegisterEventHandler(func(e events.PlayerInfo) { slots[e.Info.Name] = e.Index })

	if err := parser.ParseToEnd(); err != nil {
		t.Fatal(err)
	}
	if got, ok := slots["fifth"]; !ok || got != 4 {
		t.Fatalf("player sent for slot 4 reported in slot %d (present=%v); all: %v", got, ok, slots)
	}
}
