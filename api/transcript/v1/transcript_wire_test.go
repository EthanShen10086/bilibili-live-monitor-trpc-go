package transcript

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestTranscriptServicePathsAndFieldNumbers(t *testing.T) {
	if TranscriptServiceServer_ServiceDesc.ServiceName != "trpc.transcript.v1.TranscriptService" {
		t.Fatal(TranscriptServiceServer_ServiceDesc.ServiceName)
	}
	want := map[string]bool{
		"/trpc.transcript.v1.TranscriptService/StartLiveJob": false,
		"/trpc.transcript.v1.TranscriptService/StopLiveJob":  false,
	}
	for _, m := range TranscriptServiceServer_ServiceDesc.Methods {
		if _, ok := want[m.Name]; ok {
			want[m.Name] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Fatal("missing RPC", name)
		}
	}

	start := (&StartLiveJobRequest{}).ProtoReflect().Descriptor()
	assertField(t, start, "room_id", 1)
	assertField(t, start, "display_name", 2)
	assertField(t, start, "title", 3)
	assertField(t, start, "live_time", 4)
	assertField(t, start, "source_event_id", 5)

	stop := (&StopLiveJobRequest{}).ProtoReflect().Descriptor()
	assertField(t, stop, "room_id", 1)

	rsp := (&JobResponse{}).ProtoReflect().Descriptor()
	assertField(t, rsp, "ok", 1)
	assertField(t, rsp, "created", 2)
	assertField(t, rsp, "error", 3)
	assertField(t, rsp, "job", 4)

	encoded, err := proto.Marshal(&StartLiveJobRequest{
		RoomId:        1616,
		DisplayName:   "anchor",
		Title:         "live",
		LiveTime:      "2026-10-04T12:00:00.000Z",
		SourceEventId: "live-1616-2026-10-04T12:00:00.000Z",
	})
	if err != nil {
		t.Fatal(err)
	}
	var decoded StartLiveJobRequest
	if err = proto.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.GetRoomId() != 1616 || decoded.GetSourceEventId() != "live-1616-2026-10-04T12:00:00.000Z" {
		t.Fatal(decoded.GetRoomId(), decoded.GetSourceEventId())
	}
}

func assertField(t *testing.T, desc protoreflect.MessageDescriptor, name protoreflect.Name, number protoreflect.FieldNumber) {
	t.Helper()
	field := desc.Fields().ByName(name)
	if field == nil || field.Number() != number {
		t.Fatalf("%s field %s number", desc.Name(), name)
	}
}
