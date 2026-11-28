package protocol

import "testing"

func TestClientInfo(t *testing.T) {
	in := ClientInfo{SDK: "litescale-go", Version: "0.1.0", Platform: "ios", Arch: "arm64"}
	got, err := ParseClientInfo(in.String())
	if err != nil || got != in {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	for _, bad := range []string{"", "litescale-go/0.1.0", "x (", " (ios; arm64)"} {
		if _, err := ParseClientInfo(bad); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}
