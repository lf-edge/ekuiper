// Copyright 2022-2024 EMQ Technologies Co., Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cast

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTimeToAndFromMilli(t *testing.T) {
	err := SetTimeZone("Asia/Shanghai")
	require.NoError(t, err)
	tests := []struct {
		m int64
		t time.Time
	}{
		{int64(1579140864913), time.Date(2020, time.January, 16, 10, 14, 24, 913000000, GetConfiguredTimeZone())},
		{int64(4913), time.Date(1970, time.January, 1, 8, 0, 4, 913000000, GetConfiguredTimeZone())},
		{int64(2579140864913), time.Date(2051, time.September, 24, 12, 1, 4, 913000000, GetConfiguredTimeZone())},
		{int64(-1579140864913), time.Date(1919, time.December, 18, 5, 45, 35, 87000000, GetConfiguredTimeZone())},
		{int64(-62135596800000), time.Time{}.In(GetConfiguredTimeZone())},
		{int64(16725225600000), time.Date(2500, time.January, 1, 8, 0, 0, 0, GetConfiguredTimeZone())},
	}
	for i, tt := range tests {
		time := TimeFromUnixMilli(tt.m)
		assert.Equal(t, tt.t, time, "%d time from milli result mismatch:\n\nexp=%#v\n\ngot=%#v", i, tt.t, time)

		milli := TimeToUnixMilli(tt.t)
		assert.Equal(t, tt.m, milli, "%d time to milli result mismatch:\n\nexp=%#v\n\ngot=%#v", i, tt.m, milli)
	}

	// One nanosecond before the epoch belongs to the previous millisecond.
	assert.Equal(t, int64(-1), TimeToUnixMilli(time.Unix(0, -1)))
}

func TestFormatTime(t *testing.T) {
	date := time.Date(2020, time.January, 16, 2, 14, 24, 913000000, time.UTC)
	tests := []struct {
		format  string
		want    string
		wantErr bool
	}{
		{
			format:  "YYYY-MM-dd HH:mm:ssSSS",
			want:    "2020-01-16 02:14:24.913",
			wantErr: false,
		},
		{
			format:  "YYYY-MM-dd T HH:mm:ss",
			want:    "2020-01-16 T 02:14:24",
			wantErr: false,
		},
		{
			format:  "YYY",
			want:    "2020",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		got, err := FormatTime(date, tt.format)
		if tt.wantErr {
			assert.Error(t, err)
			continue
		}
		assert.NoError(t, err)
		assert.Equal(t, tt.want, got)
	}

	// hh is the 12-hour clock: 14:05 is 02:05 PM, not 14:05 PM
	got, err := FormatTime(time.Date(2020, time.January, 16, 14, 5, 0, 0, time.UTC), "hh:mm a")
	assert.NoError(t, err)
	assert.Equal(t, "02:05 PM", got)
}

func TestParseTime(t *testing.T) {
	err := SetTimeZone("Asia/Shanghai")
	require.NoError(t, err)
	tests := []struct {
		d       time.Time
		t       string
		f       string
		wantErr bool
	}{
		{
			time.Date(2020, time.January, 16, 2, 14, 24, 913000000, GetConfiguredTimeZone()),
			"2020-01-16 02:14:24.913",
			"YYYY-MM-dd HH:mm:ssSSS",
			false,
		},
		{
			time.Date(2020, time.January, 16, 2, 14, 24, 0, GetConfiguredTimeZone()),
			"2020-01-16 02:14:24",
			"YYYY-MM-dd HH:mm:ss",
			false,
		},
		{
			time.Date(2020, time.January, 16, 2, 14, 24, 0, GetConfiguredTimeZone()),
			"2020-01-16 02:14:24",
			"",
			false,
		},
		{
			time.Time{},
			"2020",
			"YYY",
			true,
		},
	}
	for _, tt := range tests {
		date, err := ParseTime(tt.t, tt.f)
		if tt.wantErr {
			assert.Error(t, err)
			continue
		}
		assert.NoError(t, err)
		assert.Equal(t, tt.d, date)
	}
}

func TestInterfaceToTime(t *testing.T) {
	err := SetTimeZone("Asia/Shanghai")
	require.NoError(t, err)
	// Millisecond timestamps for 2022 do not fit in a 32-bit int.
	intMillis := int64(1_649_830_952_233)
	if strconv.IntSize == 32 {
		intMillis = 233
	}
	tests := []struct {
		i       interface{}
		f       string
		want    time.Time
		wantErr bool
	}{
		{
			"2022-04-13 06:22:32.233",
			"YYYY-MM-dd HH:mm:ssSSS",
			time.Date(2022, time.April, 13, 6, 22, 32, 233000000, GetConfiguredTimeZone()),
			false,
		},
		{
			"2022-04-13 6:22:32.2",
			"YYYY-MM-dd h:m:sS",
			time.Date(2022, time.April, 13, 6, 22, 32, 200000000, GetConfiguredTimeZone()),
			false,
		},
		{
			"2022-04-13 6:22:32.23",
			"YYYY-MM-dd h:m:sSS",
			time.Date(2022, time.April, 13, 6, 22, 32, 230000000, GetConfiguredTimeZone()),
			false,
		},
		{
			"2022-04-13 Wed 06:22:32.233",
			"YYYY-MM-dd EEE HH:m:ssSSS",
			time.Date(2022, time.April, 13, 6, 22, 32, 233000000, GetConfiguredTimeZone()),
			false,
		},
		{
			"2022-04-13 Wednesday 06:22:32.233",
			"YYYY-MM-dd EEEE HH:m:ssSSS",
			time.Date(2022, time.April, 13, 6, 22, 32, 233000000, GetConfiguredTimeZone()),
			false,
		},
		{
			int(intMillis),
			"YYYY-MM-dd HH:mm:ssSSS",
			time.UnixMilli(intMillis).In(GetConfiguredTimeZone()),
			false,
		},
		{
			int64(1649830952233),
			"YYYY-MM-dd HH:mm:ssSSS",
			time.Date(2022, time.April, 13, 14, 22, 32, 233000000, GetConfiguredTimeZone()),
			false,
		},
		{
			float64(1649830952233),
			"YYYY-MM-dd HH:mm:ssSSS",
			time.Date(2022, time.April, 13, 14, 22, 32, 233000000, GetConfiguredTimeZone()),
			false,
		},
		{
			time.Date(2022, time.April, 13, 14, 22, 32, 233000000, GetConfiguredTimeZone()),
			"YYYY-MM-dd HH:mm:ssSSS",
			time.Date(2022, time.April, 13, 14, 22, 32, 233000000, GetConfiguredTimeZone()),
			false,
		},
		{
			"2022-04-13 06:22:32.233",
			"YYYy-MM-dd HH:mm:ssSSS",
			time.Date(2022, time.April, 13, 6, 22, 32, 233000000, time.Local),
			true,
		},
		{
			struct{}{},
			"YYYY-MM-dd HH:mm:ssSSS",
			time.Date(2022, time.April, 13, 14, 22, 32, 233000000, time.Local),
			true,
		},
	}
	for _, tt := range tests {
		got, err := InterfaceToTime(tt.i, tt.f)
		if tt.wantErr {
			assert.Error(t, err)
			continue
		}
		assert.NoError(t, err)
		assert.Equal(t, tt.want, got)
	}
}

func TestInterfaceToUnixMilli(t *testing.T) {
	err := SetTimeZone("Asia/Shanghai")
	require.NoError(t, err)
	// Millisecond timestamps for 2022 do not fit in a 32-bit int.
	intMillis := int64(1_649_802_152_233)
	if strconv.IntSize == 32 {
		intMillis = 233
	}
	tests := []struct {
		i       interface{}
		f       string
		want    int64
		wantErr bool
	}{
		{
			"2022-04-13 06:22:32.233",
			"YYYY-MM-dd HH:mm:ssSSS",
			1649802152233,
			false,
		},
		{
			int(intMillis),
			"YYYY-MM-dd HH:mm:ssSSS",
			intMillis,
			false,
		},
		{
			int64(1649802152233),
			"YYYY-MM-dd HH:mm:ssSSS",
			1649802152233,
			false,
		},
		{
			float64(1649802152233),
			"YYYY-MM-dd HH:mm:ssSSS",
			1649802152233,
			false,
		},
		{
			time.Date(2022, time.April, 13, 6, 22, 32, 233000000, GetConfiguredTimeZone()),
			"YYYY-MM-dd HH:mm:ssSSS",
			1649802152233,
			false,
		},
		{
			"2022-04-13 06:22:32.233",
			"YYYy-MM-dd HH:mm:ssSSS",
			1649802152233,
			true,
		},
		{
			struct{}{},
			"YYYY-MM-dd HH:mm:ssSSS",
			1649802152233,
			true,
		},
	}
	for _, tt := range tests {
		got, err := InterfaceToUnixMilli(tt.i, tt.f)
		if tt.wantErr {
			assert.Error(t, err)
			continue
		}
		assert.NoError(t, err)
		assert.Equal(t, tt.want, got)
	}
}

func TestConvertDuration(t *testing.T) {
	_, err := ConvertDuration("100")
	require.Error(t, err)

	t1, err := ConvertDuration(100)
	require.NoError(t, err)
	require.Equal(t, 100*time.Millisecond, t1)

	t2, err := ConvertDuration("100s")
	require.NoError(t, err)
	require.Equal(t, 100*time.Second, t2)
}

func TestConvertFormat(t *testing.T) {
	s, err := convertFormat("yyyy-MM-ddTHH:mm:ssSS\\ZXX")
	require.NoError(t, err)
	require.Equal(t, "2006-01-02T15:04:05.00Z-0700", s)

	_, err = convertFormat("\\")
	require.Error(t, err)

	s, err = convertFormat("yyyy-MM-dd HH:mm:ssSSSSSSSXX")
	require.NoError(t, err)
	require.Equal(t, "2006-01-02 15:04:05.0000000-0700", s)

	d, err := time.Parse("2006-01-02 15:04:05.0000000-0700", `2024-06-10 05:54:39.6574979-0700`)
	require.NoError(t, err)
	require.Equal(t, int64(1718024079657497900), d.UnixNano())
}

func TestParseTimeFormats(t *testing.T) {
	err := SetTimeZone("UTC")
	require.NoError(t, err)
	tsstr := "2023-12-16 00:15"
	tts, err := ParseTimeByFormats(tsstr, []string{"2006-01-02 15:04", "2006-01-02 15-04-05"})
	require.NoError(t, err)

	timeString := "2023-12-16T00:15:00Z"
	tt, _ := time.Parse(time.RFC3339, timeString)
	require.Equal(t, tt, tts)
}

func TestPadFractionalSeconds(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"2025-06-04T08:54:00.7Z", "2025-06-04T08:54:00.700Z"},
		{"2025-06-04T08:54:00.753Z", "2025-06-04T08:54:00.753Z"},
		{"2025-06-04T08:54:00.123456789Z", "2025-06-04T08:54:00.123456789Z"},

		{"2025-06-04T08:54:00.12+08:00", "2025-06-04T08:54:00.120+08:00"},
		{"2025-06-04T08:54:00.753UTC", "2025-06-04T08:54:00.753UTC"},

		{"2025-06-04T08:54:00.7", "2025-06-04T08:54:00.700"},
		{"2025-06-04T08:54:00.123456789", "2025-06-04T08:54:00.123456789"},

		{"2025-06-04T08:54:00.", "2025-06-04T08:54:00.000"},
		{"2025-06-04T08:54:00", "2025-06-04T08:54:00"},
	}

	for _, tt := range tests {
		got := padFractionalSeconds(tt.input)
		if got != tt.expected {
			t.Errorf("padFractionalSeconds(%q) = %q, want %q", tt.input, got, tt.expected)
		}
	}
}

func TestParseTimeDeclaredFractionWidth(t *testing.T) {
	for _, tt := range []struct {
		input  string
		format string
		want   time.Time
	}{
		{
			"2024-06-10T05:00:00.65Z-0700",
			`yyyy-MM-ddTHH:mm:ssSS\ZXX`,
			time.Date(2024, 6, 10, 12, 0, 0, 650000000, time.UTC),
		},
		{
			"2024/06/10 05:54:39.6574979 +05:30",
			"yyyy/MM/dd HH:mm:ssSSSSSSS XXX",
			time.Date(2024, 6, 10, 0, 24, 39, 657497900, time.UTC),
		},
		{
			"04/07/2024 05:00:00.65",
			"dd/MM/yyyy HH:mm:ssSS",
			time.Date(2024, 7, 4, 5, 0, 0, 650000000, GetConfiguredTimeZone()).UTC(),
		},
		{
			"2024-06-10T05:54:39.6Z-0700",
			`yyyy-MM-ddTHH:mm:ssSSS\ZXX`,
			time.Date(2024, 6, 10, 12, 54, 39, 600000000, time.UTC),
		},
		{
			"2024-06-10T05:54:39.65Z",
			"",
			time.Date(2024, 6, 10, 5, 54, 39, 650000000, time.UTC),
		},
	} {
		got, err := ParseTime(tt.input, tt.format)
		require.NoError(t, err, tt.input)
		assert.Equal(t, tt.want, got.UTC(), tt.input)
	}
}

func TestParseTimeDeclaredFractionLocation(t *testing.T) {
	previous := GetConfiguredTimeZone()
	t.Cleanup(func() { localTimeZone = previous })
	require.NoError(t, SetTimeZone("Asia/Shanghai"))
	year, month, day := time.Now().In(localTimeZone).Date()

	for _, tt := range []struct {
		input, format string
		want          time.Time
	}{
		{"2025-06-04T08:54:00.753Z", `YYYY-MM-ddTHH:mm:ssSSS\Z`, time.Date(2025, 6, 4, 0, 54, 0, 753000000, time.UTC)},
		{"2025-06-04T08:54:00.7530000Z", `YYYY-MM-ddTHH:mm:ssSSSSSSS\Z`, time.Date(2025, 6, 4, 0, 54, 0, 753000000, time.UTC)},
		{"2024/06/10 05:00:00.65 +05:30", "yyyy/MM/dd HH:mm:ssSS XXX", time.Date(2024, 6, 9, 23, 30, 0, 650000000, time.UTC)},
		{"31/12 05:00:00.65 +05:30", "dd/MM HH:mm:ssSS XXX", time.Date(year, 12, 31, 5, 0, 0, 650000000, time.FixedZone("", 5*3600+30*60)).UTC()},
		{"05:00:00.65 +05:30", "HH:mm:ssSS XXX", time.Date(year, month, day, 5, 0, 0, 650000000, time.FixedZone("", 5*3600+30*60)).UTC()},
		{"31/12 05:00:00.65", "dd/MM HH:mm:ssSS", time.Date(year, 12, 31, 5, 0, 0, 650000000, localTimeZone).UTC()},
	} {
		got, err := ParseTime(tt.input, tt.format)
		require.NoError(t, err, tt.input)
		assert.Equal(t, tt.want, got.UTC(), tt.input)
	}
}

func TestParseTimeFractionWithoutDate(t *testing.T) {
	got, err := ParseTime("05:00:00.65", "HH:mm:ssSS")
	require.NoError(t, err)
	assert.NotZero(t, got.Year())
	assert.Equal(t, "05:00:00.650", got.Format("15:04:05.000"))
}

func TestParseTimeIssue(t *testing.T) {
	err := SetTimeZone("UTC")
	require.NoError(t, err)
	target := `2025-06-04T08:54:00.7530000Z`
	format := `YYYY-MM-ddTHH:mm:ssSSSSSSS\Z`
	t1, err := ParseTime(target, format)
	require.NoError(t, err)
	require.Equal(t, "2025-06-04 08:54:00.753 +0000 UTC", t1.String())
}

func TestTimeFormatQuotes(t *testing.T) {
	for _, format := range []string{"yyyy'", "yyyy'abc", "'", "yyyy'''", "'abc''"} {
		t.Run(format, func(t *testing.T) {
			_, err := convertFormat(format)
			require.EqualError(t, err, fmt.Sprintf("invalid time format %q: unterminated quote", format))
		})
	}
	for _, tt := range []struct{ format, want string }{
		{"'day 'yyyy", "day 2006"},
		{"yyyy''", "2006'"},
		{"''", "'"},
		{"'日期'yyyy", "日期2006"},
		{"'o''clock'", "o'clock"},
		{"'abc'''", "abc'"},
		{"''''", "''"},
		{`yyyy\'`, "2006'"},
		{`'a\'yyyy`, `a\2006`},
	} {
		t.Run(tt.format, func(t *testing.T) {
			got, err := convertFormat(tt.format)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestFormatTimeUnterminatedQuote(t *testing.T) {
	_, err := FormatTime(time.Date(2020, 1, 16, 0, 0, 0, 0, time.UTC), "yyyy'")
	require.ErrorContains(t, err, "unterminated quote")
}

func TestParseTimeUnterminatedQuote(t *testing.T) {
	// Automatic parsing could accept this date, but the explicit format is invalid.
	_, err := ParseTime("2020-01-16 02:14:24", "yyyy'abc")
	require.ErrorContains(t, err, "unterminated quote")
}
