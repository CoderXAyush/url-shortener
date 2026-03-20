package base62

import "testing"

func TestEncode(t *testing.T) {
	tests := []struct {
		name     string
		input    uint64
		expected string
	}{
		{name: "Zero", input: 0, expected: "a"},
		{name: "Single digit", input: 1, expected: "b"},
		{name: "Base boundary", input: 61, expected: "9"},
		{name: "Two chars", input: 62, expected: "ba"},
		{name: "Large number", input: 100000, expected: "Aa4"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Encode(tt.input); got != tt.expected {
				t.Errorf("Encode(%d) = %q, want %q", tt.input, got, tt.expected)
			}
		})
	}
}

func TestDecode(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    uint64
		wantErr bool
	}{
		{name: "Zero", input: "a", want: 0, wantErr: false},
		{name: "Single digit", input: "b", want: 1, wantErr: false},
		{name: "Two chars", input: "ba", want: 62, wantErr: false},
		{name: "Invalid char", input: "!", want: 0, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Decode(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("Decode(%q) error = %v, wantErr %v", tt.input, err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("Decode(%q) = %d, want %d", tt.input, got, tt.want)
			}
		})
	}
}

func TestRoundTrip(t *testing.T) {
	inputs := []uint64{0, 1, 61, 62, 100, 1000, 100000, 999999999}
	for _, id := range inputs {
		encoded := Encode(id)
		decoded, err := Decode(encoded)
		if err != nil {
			t.Errorf("Decode(Encode(%d)) returned error: %v", id, err)
			continue
		}
		if decoded != id {
			t.Errorf("RoundTrip(%d): Encode=%q, Decode=%d", id, encoded, decoded)
		}
	}
}

func BenchmarkEncode(b *testing.B) {
	for i := 0; i < b.N; i++ {
		Encode(uint64(i))
	}
}

func BenchmarkDecode(b *testing.B) {
	for i := 0; i < b.N; i++ {
		Decode("cAi4")
	}
}
