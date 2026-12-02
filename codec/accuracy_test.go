// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"testing"
)

// A real read into a string used to be formatted as the float64 it widens
// to, so 0.1 came back as 0.10000000149011612 and the largest real as
// 3.4028234663852886e+38, digits the column never held. It is the shortest
// text that reads back as the same real, as PostgreSQL prints it.
func TestFloat4AsStringIsTheRealsOwnDigits(t *testing.T) {
	tests := map[float32]string{
		0.1:                         "0.1",
		math.MaxFloat32:             "3.4028235e+38",
		1.1754944e-38:               "1.1754944e-38",
		math.SmallestNonzeroFloat32: "1e-45",
		16777216:                    "1.6777216e+07",
		-1.5:                        "-1.5",
	}
	for f, want := range tests {
		src := binary.BigEndian.AppendUint32(nil, math.Float32bits(f))
		var got string
		if err := Scan(Float4, 1, src, &got); err != nil || got != want {
			t.Errorf("Scan(float4 %v) into string = %q, %v; want %q", f, got, err, want)
		}
	}
}

// PostgreSQL's time runs to 24:00:00 inclusive. The binary form of 24:00:00
// used to be formatted through a time.Time, which wrapped it to 00:00:00, the
// other end of the day.
func TestTimeOfDayKeepsTwentyFourHundred(t *testing.T) {
	tests := map[int64]string{
		0:              "00:00:00",
		86_400_000_000: "24:00:00",
		86_399_999_999: "23:59:59.999999",
		45_296_500_000: "12:34:56.5",
		3_600_000_001:  "01:00:00.000001",
	}
	for micros, want := range tests {
		src := binary.BigEndian.AppendUint64(nil, uint64(micros))
		var got string
		if err := Scan(Time, 1, src, &got); err != nil || got != want {
			t.Errorf("Scan(time %d µs) into string = %q, %v; want %q", micros, got, err, want)
		}
		natural, err := Natural(Time, 1, src)
		if err != nil || natural != want {
			t.Errorf("Natural(time %d µs) = %v, %v; want %q", micros, natural, err, want)
		}
	}
}

// A json or jsonb number decoded as a natural value used to become a
// float64: 1.000000000000000000001 came back as 1, 12345678901234567891 as
// 12345678901234567000, and 1e400, which PostgreSQL stores, failed to decode
// at all. Numbers are json.Number, the digits as the server sent them, which
// encoding/json writes back unchanged.
func TestJSONNumbersKeepEveryDigit(t *testing.T) {
	for _, number := range []string{"1.000000000000000000001", "12345678901234567891", "1e400", "-0.0", "3"} {
		src := []byte(`{"n": ` + number + `, "a": [` + number + `]}`)
		value, err := Natural(JSON, 0, src)
		if err != nil {
			t.Errorf("Natural(json %s) error = %v", number, err)
			continue
		}
		object, _ := value.(map[string]any)
		array, _ := object["a"].([]any)
		if got, ok := object["n"].(json.Number); !ok || string(got) != number || len(array) != 1 || array[0] != json.Number(number) {
			t.Errorf("Natural(json %s) = %#v, want the number's own digits", number, value)
		}
	}
}
