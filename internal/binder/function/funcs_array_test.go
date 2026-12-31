// Copyright 2023 EMQ Technologies Co., Ltd.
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

package function

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lf-edge/ekuiper/v2/internal/conf"
	"github.com/lf-edge/ekuiper/v2/internal/pkg/def"
	kctx "github.com/lf-edge/ekuiper/v2/internal/topo/context"
	"github.com/lf-edge/ekuiper/v2/internal/topo/state"
	"github.com/lf-edge/ekuiper/v2/pkg/ast"
)

func TestArrayCommonFunctions(t *testing.T) {
	contextLogger := conf.Log.WithField("rule", "testExec")
	ctx := kctx.WithValue(kctx.Background(), kctx.LoggerKey, contextLogger)
	tempStore, _ := state.CreateStore("mockRule0", def.AtMostOnce)
	fctx := kctx.NewDefaultFuncContext(ctx.WithMeta("mockRule0", "test", tempStore), 2)
	tests := []struct {
		name   string
		args   []interface{}
		result interface{}
	}{
		{
			name: "array_create",
			args: []interface{}{
				1, "2", 3,
			},
			result: []interface{}{
				1, "2", 3,
			},
		},
		{
			name: "array_position",
			args: []interface{}{
				1, 2,
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_position",
			args: []interface{}{
				[]interface{}{3, 2, 1},
				1,
			},
			result: 2,
		},
		{
			name: "array_position",
			args: []interface{}{
				[]interface{}{3, 2, 1},
				4,
			},
			result: -1,
		},
		{
			name: "array_positions",
			args: []interface{}{
				[]interface{}{1, 2, 2, 3, 2},
				2,
			},
			result: []interface{}{1, 2, 4},
		},
		{
			name: "array_positions",
			args: []interface{}{
				[]interface{}{1, 2, 3},
				4,
			},
			result: []interface{}{},
		},
		{
			name:   "array_positions",
			args:   []interface{}{1, 2},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "length",
			args: []interface{}{
				[]interface{}{1, 2, 3},
			},
			result: 3,
		},
		{
			name: "element_at",
			args: []interface{}{
				1, 2,
			},
			result: fmt.Errorf("first argument should be []interface{} or map[string]interface{}"),
		},
		{
			name: "element_at",
			args: []interface{}{
				[]interface{}{1, 2, 3}, 4,
			},
			result: errorArrayIndex,
		},
		{
			name: "element_at",
			args: []interface{}{
				[]interface{}{1, 2, 3}, -4,
			},
			result: errorArrayIndex,
		},
		{
			name: "element_at",
			args: []interface{}{
				[]interface{}{1, 2, 3}, 1,
			},
			result: 2,
		},
		{
			name: "element_at",
			args: []interface{}{
				[]interface{}{1, 2, 3}, -1,
			},
			result: 3,
		},
		{
			name: "array_contains",
			args: []interface{}{
				1, 2,
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_contains",
			args: []interface{}{
				[]interface{}{1, 2}, 2,
			},
			result: true,
		},
		{
			name: "array_contains",
			args: []interface{}{
				[]interface{}{1, 2}, 3,
			},
			result: false,
		},
		{
			name: "array_remove",
			args: []interface{}{
				[]interface{}{3, 1, 2}, 1,
			},
			result: []interface{}{3, 2},
		},
		{
			name: "array_remove",
			args: []interface{}{
				[]interface{}{'a', 'b', 'c'}, 'c',
			},
			result: []interface{}{'a', 'b'},
		},
		{
			name: "array_remove",
			args: []interface{}{
				[]interface{}{1, 2, 3, 4, 3}, 3,
			},
			result: []interface{}{1, 2, 4},
		},
		{
			name: "array_remove",
			args: []interface{}{
				[]interface{}{3, 3, 3}, 3,
			},
			result: []interface{}{},
		},
		{
			name: "array_last_position",
			args: []interface{}{
				[]interface{}{5, nil, 5}, 5,
			},
			result: 2,
		},
		{
			name: "array_last_position",
			args: []interface{}{
				[]interface{}{5, nil, 5}, "hello",
			},
			result: -1,
		},
		{
			name: "array_last_position",
			args: []interface{}{
				[]interface{}{5, nil, 7}, 5,
			},
			result: 0,
		},
		{
			name: "array_last_position",
			args: []interface{}{
				1, 2,
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_last_position",
			args: []interface{}{
				[]interface{}{5, "hello", nil}, nil,
			},
			result: 2,
		},
		{
			name: "array_contains_any",
			args: []interface{}{
				[]interface{}{1, 2, 3}, []interface{}{0, 2, 4},
			},
			result: true,
		},
		{
			name: "array_contains_any",
			args: []interface{}{
				[]interface{}{1, 2, 3}, []interface{}{4, "hello", 6},
			},
			result: false,
		},
		{
			name: "array_contains_any",
			args: []interface{}{
				nil, []interface{}{4, "hello", 6},
			},
			result: false,
		},
		{
			name: "array_contains_any",
			args: []interface{}{
				[]interface{}{1, 2, 3}, []interface{}{},
			},
			result: false,
		},
		{
			name: "array_contains_any",
			args: []interface{}{
				[]interface{}{1, 2, 3, 4}, 1,
			},
			result: errorArraySecondArgumentNotArrayError,
		},
		{
			name: "array_intersect",
			args: []interface{}{
				[]interface{}{1, 1, 2, 3}, []interface{}{1, 3, 4},
			},
			result: []interface{}{1, 3},
		},
		{
			name: "array_intersect",
			args: []interface{}{
				[]interface{}{"hello", "ekuiper", 2, 3}, []interface{}{"ekuiper", 3, 4},
			},
			result: []interface{}{"ekuiper", 3},
		},
		{
			name: "array_intersect",
			args: []interface{}{
				[]interface{}{"hello", "ekuiper", 2, 3}, "ekuiper",
			},
			result: errorArraySecondArgumentNotArrayError,
		},
		{
			name: "array_intersect",
			args: []interface{}{
				"1", []interface{}{1, 2, 3},
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_union",
			args: []interface{}{
				[]interface{}{1, 1, 2, 3}, []interface{}{1, 3, 4},
			},
			result: []interface{}{1, 2, 3, 4},
		},
		{
			name: "array_union",
			args: []interface{}{
				[]interface{}{"hello", "ekuiper", 2, 3}, []interface{}{"ekuiper", 3, 4},
			},
			result: []interface{}{"hello", "ekuiper", 2, 3, 4},
		},
		{
			name: "array_union",
			args: []interface{}{
				[]interface{}{1, 1, 2, 3}, "ekuiper",
			},
			result: errorArraySecondArgumentNotArrayError,
		},
		{
			name: "array_union",
			args: []interface{}{
				"1", []interface{}{1, 2, 3},
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_max",
			args: []interface{}{
				[]interface{}{1},
			},
			result: int64(1),
		},
		{
			name: "array_max",
			args: []interface{}{
				[]interface{}{1, nil, 3},
			},
			result: int64(3),
		},
		{
			name: "array_max",
			args: []interface{}{
				[]interface{}{1, "4", 3},
			},
			result: errors.New("requires int64 but found string(4)"),
		},
		{
			name: "array_max",
			args: []interface{}{
				[]interface{}{1, "a4a", 3},
			},
			result: errors.New("requires int64 but found string(a4a)"),
		},
		{
			name: "array_max",
			args: []interface{}{
				[]interface{}{1.2, 4.2, 3.0},
			},
			result: 4.2,
		},
		{
			name: "array_max",
			args: []interface{}{
				[]interface{}{1, 3.2, 4.1, 2},
			},
			result: int64(4),
		},
		{
			name: "array_avg",
			args: []interface{}{
				[]interface{}{1, 2},
			},
			result: float64(1.5),
		},
		{
			name: "array_avg",
			args: []interface{}{
				[]interface{}{1, nil, 3.0},
			},
			result: float64(2),
		},
		{
			name: "array_avg",
			args: []interface{}{
				[]interface{}{nil, nil},
			},
			result: nil,
		},
		{
			name: "array_avg",
			args: []interface{}{
				[]interface{}{1, "2"},
			},
			result: errors.New("cannot convert string(2) to float64"),
		},
		{
			name: "array_min",
			args: []interface{}{
				[]interface{}{1, nil, 3},
			},
			result: int64(1),
		},
		{
			name: "array_min",
			args: []interface{}{
				[]interface{}{1, "0", 3},
			},
			result: errors.New("requires int64 but found string(0)"),
		},
		{
			name: "array_min",
			args: []interface{}{
				[]interface{}{1.2, 4.2, 3.0},
			},
			result: 1.2,
		},
		{
			name: "array_min",
			args: []interface{}{
				[]interface{}{1, "a4a", 3},
			},
			result: errors.New("requires int64 but found string(a4a)"),
		},
		{
			name: "array_min",
			args: []interface{}{
				[]interface{}{1, 3.2, 4.1, 2},
			},
			result: int64(1),
		},
		{
			name: "array_except",
			args: []interface{}{
				[]interface{}{1, 2, 3}, []interface{}{1, 3, 4},
			},
			result: []interface{}{2},
		},
		{
			name: "array_except",
			args: []interface{}{
				[]interface{}{1, 2, 3}, []interface{}{4, 5, 6},
			},
			result: []interface{}{1, 2, 3},
		},
		{
			name: "array_except",
			args: []interface{}{
				[]interface{}{1, 2, 1, 2, 3}, []interface{}{1, 2, 1, 1, 2, 2, 4},
			},
			result: []interface{}{3},
		},
		{
			name: "array_except",
			args: []interface{}{
				[]interface{}{1, 1, 1, 1, 3}, []interface{}{4},
			},
			result: []interface{}{1, 3},
		},
		{
			name: "repeat",
			args: []interface{}{
				1, 5,
			},
			result: []interface{}{1, 1, 1, 1, 1},
		},
		{
			name: "repeat",
			args: []interface{}{
				1, "hellow",
			},
			result: errorArraySecondArgumentNotIntError,
		},
		{
			name: "repeat",
			args: []interface{}{
				"hello", 3,
			},
			result: []interface{}{"hello", "hello", "hello"},
		},
		{
			name: "repeat",
			args: []interface{}{
				"rockset", 0,
			},
			result: []interface{}{},
		},
		{
			name: "repeat",
			args: []interface{}{
				"a", int64(2),
			},
			result: []interface{}{"a", "a"},
		},
		{
			name: "repeat",
			args: []interface{}{
				"a", int64(-1),
			},
			result: fmt.Errorf("count must be greater than or equal to 0"),
		},
		{
			name: "sequence",
			args: []interface{}{
				1, 5,
			},
			result: []interface{}{1, 2, 3, 4, 5},
		},
		{
			name: "sequence",
			args: []interface{}{
				"1", 10, 2,
			},
			result: errorArrayFirstArgumentNotIntError,
		},
		{
			name: "sequence",
			args: []interface{}{
				1, "6", 2,
			},
			result: errorArraySecondArgumentNotIntError,
		},
		{
			name: "sequence",
			args: []interface{}{
				1, 7, "1",
			},
			result: errorArrayThirdArgumentNotIntError,
		},
		{
			name: "sequence",
			args: []interface{}{
				1, 10, 2,
			},
			result: []interface{}{1, 3, 5, 7, 9},
		},
		{
			name: "sequence",
			args: []interface{}{
				10, 1, -3,
			},
			result: []interface{}{10, 7, 4, 1},
		},
		{
			name: "sequence",
			args: []interface{}{
				int64(1), int64(7), int64(3),
			},
			result: []interface{}{1, 4, 7},
		},
		{
			name: "sequence",
			args: []interface{}{
				int64(3), float64(1),
			},
			result: []interface{}{3, 2, 1},
		},
		{
			name: "sequence",
			args: []interface{}{
				1.5, 3,
			},
			result: errorArrayFirstArgumentNotIntError,
		},
		{
			name: "sequence",
			args: []interface{}{
				int64(1), int64(5), int64(-1),
			},
			result: fmt.Errorf("invalid step: should be positive when start is less than stop"),
		},
		{
			name: "sequence",
			args: []interface{}{
				int64(5), int64(1), int64(1),
			},
			result: fmt.Errorf("invalid step: should be negative when start is greater than stop"),
		},
		{
			name: "sequence",
			args: []interface{}{
				2, 2, -1,
			},
			result: []interface{}{2},
		},
		{
			name: "array_cardinality",
			args: []interface{}{
				[]interface{}{1, 2, 3},
			},
			result: 3,
		},
		{
			name: "array_cardinality",
			args: []interface{}{
				1, 2, 3,
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_flatten",
			args: []interface{}{
				[]interface{}{
					[]interface{}{1, 2, 3},
				},
			},
			result: []interface{}{1, 2, 3},
		},
		{
			name: "array_flatten",
			args: []interface{}{
				1, 2,
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_flatten",
			args: []interface{}{
				[]interface{}{1, 2, 3},
			},
			result: []interface{}{1, 2, 3},
		},
		{
			name: "array_flatten",
			args: []interface{}{
				[]interface{}{
					[]interface{}{1, 2, 3},
					[]interface{}{4, 5, 6},
				},
			},
			result: []interface{}{1, 2, 3, 4, 5, 6},
		},
		{
			name: "array_flatten",
			args: []interface{}{
				[]interface{}{
					[]interface{}{1, 2, 3},
					4,
				},
			},
			result: []interface{}{1, 2, 3, 4},
		},
		{
			name: "array_distinct",
			args: []interface{}{
				[]interface{}{1, 2, 3},
			},
			result: []interface{}{1, 2, 3},
		},
		{
			name: "array_distinct",
			args: []interface{}{
				1, 1,
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_distinct",
			args: []interface{}{
				[]interface{}{1, 1, 1},
			},
			result: []interface{}{1},
		},
		{
			name: "array_distinct",
			args: []interface{}{
				[]interface{}{1, 2, 2, 1},
			},
			result: []interface{}{1, 2},
		},
		{
			name: "array_distinct",
			args: []interface{}{
				[]interface{}{map[string]any{"a": 1}, map[string]any{"a": 1}, map[string]any{"a": 2}},
			},
			result: []interface{}{map[string]any{"a": 1}, map[string]any{"a": 1}, map[string]any{"a": 2}},
		},
		{
			name: "array_distinct",
			args: []interface{}{
				[]interface{}{[]interface{}{1}, []interface{}{1}},
			},
			result: []interface{}{[]interface{}{1}, []interface{}{1}},
		},
		{
			name: "array_map",
			args: []interface{}{
				"round", []interface{}{0, 0.4, 1.2},
			},
			result: []interface{}{0.0, 0.0, 1.0},
		},
		{
			name: "array_map",
			args: []interface{}{
				123, []interface{}{1, 2, 3},
			},
			result: errorArrayFirstArgumentNotStringError,
		},
		{
			name: "array_map",
			args: []interface{}{
				"round", 1,
			},
			result: errorArraySecondArgumentNotArrayError,
		},
		{
			name: "array_map",
			args: []interface{}{
				"abs", []interface{}{0, -0.4, 1.2},
			},
			result: []interface{}{0, 0.4, 1.2},
		},
		{
			name: "array_map",
			args: []interface{}{
				"pow", []interface{}{0, -0.4, 1.2},
			},
			result: fmt.Errorf("validate pow arguments failed"),
		},
		{
			name: "array_map",
			args: []interface{}{
				"avg", []interface{}{0, -0.4, 1.2},
			},
			result: fmt.Errorf("first argument should be a scalar function."),
		},
		{
			name: "array_map",
			args: []interface{}{
				"ceil", []interface{}{0, -1, 1.2},
			},
			result: []interface{}{0.0, -1.0, 2.0},
		},
		{
			name: "array_map",
			args: []interface{}{
				"power", []interface{}{1, 2, 3},
			},
			result: fmt.Errorf("validate power arguments failed"),
		},
		{
			name: "array_join",
			args: []interface{}{
				"a", "",
			},
			result: errorArrayFirstArgumentNotArrayError,
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", "b", "c"}, 123, "a",
			},
			result: errorArraySecondArgumentNotStringError,
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", "b", "c"}, ":", 123,
			},
			result: errorArrayThirdArgumentNotStringError,
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{123, "b", "c"}, ":", "a",
			},
			result: "123:b:c",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", "b", "c"}, "",
			},
			result: "abc",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", nil, "b"}, ":",
			},
			result: "a:b",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", "b", "c"}, ":",
			},
			result: "a:b:c",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", "b", "c"}, ":,%",
			},
			result: "a:,%b:,%c",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", nil, "c"}, ":", "nullReplacementStr",
			},
			result: "a:nullReplacementStr:c",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", nil, "c"}, ":", "",
			},
			result: "a::c",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", nil, "c"}, ":",
			},
			result: "a:c",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", "b", "c"}, ":", "a",
			},
			result: "a:b:c",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", "b", "c"}, ":",
			},
			result: "a:b:c",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{nil, nil, nil}, ",", "nullReplacementStr",
			},
			result: "nullReplacementStr,nullReplacementStr,nullReplacementStr",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{nil, nil, nil}, ",",
			},
			result: "",
		},
		{
			name: "array_join",
			args: []interface{}{
				[]interface{}{"a", "b", nil}, ",",
			},
			result: "a,b",
		},
		{
			name: "array_concat",
			args: []interface{}{
				[]interface{}{1},
				[]interface{}{2},
				[]interface{}{"3"},
				[]interface{}{nil},
			},
			result: []interface{}{
				1, 2, "3", nil,
			},
		},
		{
			name: "array_concat",
			args: []interface{}{
				[]interface{}{1},
				nil,
			},
			result: []interface{}{1},
		},
		{
			name: "kvpair_array_to_obj",
			args: []interface{}{
				[]interface{}{
					map[string]interface{}{
						kvPairKName: "a",
						kvPairVName: 1,
					},
					map[string]interface{}{
						kvPairKName: "b",
						kvPairVName: []string{"foo", "bar"},
					},
				},
			},
			result: map[string]interface{}{
				"a": 1,
				"b": []string{"foo", "bar"},
			},
		},
		{
			name: "kvpair_array_to_obj",
			args: []interface{}{
				[]interface{}{
					map[string]interface{}{
						"wrongKey":  "a",
						kvPairVName: 1,
					},
				},
			},
			result: fmt.Errorf("array item should be key-value pair"),
		},
		{
			name: "kvpair_array_to_obj",
			args: []interface{}{
				[]interface{}{
					map[string]interface{}{
						kvPairKName:  "a",
						"wrongValue": 1,
					},
				},
			},
			result: fmt.Errorf("array item should be key-value pair"),
		},
		{
			name: "kvpair_array_to_obj",
			args: []interface{}{
				[]interface{}{
					map[string]interface{}{
						kvPairKName: "a",
					},
				},
			},
			result: fmt.Errorf("array item should be key-value pair"),
		},
	}

	fe := funcExecutor{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, _ := fe.ExecWithName(tt.args, fctx, tt.name)
			assert.Equal(t, tt.result, result)
		})
	}
}

func TestArrayMapMatchesScalarCalls(t *testing.T) {
	fe := funcExecutor{}
	tests := []struct {
		name   string
		values []interface{}
		want   []interface{}
	}{
		{"abs", []interface{}{-2, nil, -3}, []interface{}{2, nil, 3}},
		{"upper", []interface{}{"a", nil, "b"}, []interface{}{"A", nil, "B"}},
		{"array_cardinality", []interface{}{nil, []interface{}{1, nil}}, []interface{}{0, 1}},
		{"isnull", []interface{}{nil, 1}, []interface{}{true, false}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for i, v := range tt.values {
				result, ok := fe.ExecWithName([]interface{}{v}, nil, tt.name)
				require.True(t, ok)
				require.Equal(t, tt.want[i], result)
			}
			result, ok := fe.ExecWithName([]interface{}{tt.name, tt.values}, nil, "array_map")
			require.True(t, ok)
			require.Equal(t, tt.want, result)
		})
	}
}

func TestArrayShuffle(t *testing.T) {
	contextLogger := conf.Log.WithField("rule", "testExec")
	ctx := kctx.WithValue(kctx.Background(), kctx.LoggerKey, contextLogger)
	tempStore, _ := state.CreateStore("mockRule0", def.AtMostOnce)
	fctx := kctx.NewDefaultFuncContext(ctx.WithMeta("mockRule0", "test", tempStore), 2)
	tests := []struct {
		name   string
		args   []interface{}
		result []interface{}
	}{
		{
			name: "array_shuffle",
			args: []interface{}{
				[]interface{}{1, 2, 3},
			},
			result: []interface{}{
				[]interface{}{1, 2, 3}, []interface{}{1, 3, 2}, []interface{}{2, 1, 3}, []interface{}{2, 3, 1}, []interface{}{3, 1, 2}, []interface{}{3, 2, 1},
			},
		},
		{
			name: "array_shuffle",
			args: []interface{}{
				1,
			},
			result: []interface{}{
				errorArrayFirstArgumentNotArrayError,
			},
		},
	}

	for i, tt := range tests {
		f, ok := builtins[tt.name]
		if !ok {
			t.Fatalf("builtin %v not found", tt.name)
		}
		result, _ := f.exec(fctx, tt.args)
		flag := false
		for _, actual := range tt.result {
			if reflect.DeepEqual(result, actual) {
				flag = true
				break
			}
		}

		if !flag {
			t.Errorf("%d result mismatch,\ngot:\t%v \nwant in:\t%v", i, result, tt.result)
		}
	}
}

func TestArraySort(t *testing.T) {
	contextLogger := conf.Log.WithField("rule", "testExec")
	ctx := kctx.WithValue(kctx.Background(), kctx.LoggerKey, contextLogger)
	tempStore, _ := state.CreateStore("mockRule0", def.AtMostOnce)
	fctx := kctx.NewDefaultFuncContext(ctx.WithMeta("mockRule0", "test", tempStore), 2)
	tests := []struct {
		name   string
		args   []interface{}
		result []interface{}
	}{
		{
			name: "array_sort",
			args: []any{
				[]any{3, 2, 1},
			},

			result: []interface{}{1, 2, 3},
		},
		{
			name: "array_sort",
			args: []any{
				[]any{3, 1.6, -0.83},
			},

			result: []interface{}{-0.83, 1.6, 3},
		},
		{
			name: "array_sort",
			args: []any{
				[]any{"abc", 3, "def", 1.6, -0.83},
			},
			result: []interface{}{-0.83, 1.6, 3, "abc", "def"},
		},
	}

	for i, tt := range tests {
		f, ok := builtins[tt.name]
		if !ok {
			t.Fatalf("builtin %v not found", tt.name)
		}
		result, _ := f.exec(fctx, tt.args)
		flag := false
		if reflect.DeepEqual(result, tt.result) {
			flag = true
		}

		if !flag {
			t.Errorf("%d result mismatch,\ngot:\t%v \nwant in:\t%v", i, result, tt.result)
		}
	}
}

func TestArrayPositionsValidation(t *testing.T) {
	f, ok := builtins["array_positions"]
	require.True(t, ok)
	require.Error(t, f.val(nil, nil))
	result, ok := f.exec(nil, []interface{}{nil, 1})
	require.True(t, ok)
	require.Nil(t, result)
}

func TestArrayFuncNil(t *testing.T) {
	contextLogger := conf.Log.WithField("rule", "testExec")
	ctx := kctx.WithValue(kctx.Background(), kctx.LoggerKey, contextLogger)
	tempStore, _ := state.CreateStore("mockRule0", def.AtMostOnce)
	fctx := kctx.NewDefaultFuncContext(ctx.WithMeta("mockRule0", "test", tempStore), 2)
	oldBuiltins := builtins
	defer func() {
		builtins = oldBuiltins
	}()
	builtins = map[string]builtinFunc{}
	registerArrayFunc()
	for mathFuncName, mathFunc := range builtins {
		if mathFunc.check != nil {
			switch mathFuncName {
			case "array_create":
				r, b := mathFunc.exec(fctx, []interface{}{nil})
				require.True(t, b, fmt.Sprintf("%v failed", mathFuncName))
				require.Equal(t, r, nil, fmt.Sprintf("%v failed", mathFuncName))
				r, b = mathFunc.exec(fctx, []interface{}{nil, 1})
				require.True(t, b, fmt.Sprintf("%v failed", mathFuncName))
				require.Equal(t, r, []interface{}{1}, fmt.Sprintf("%v failed", mathFuncName))
			case "array_position", "array_last_position":
				r, b := mathFunc.exec(fctx, []interface{}{nil})
				require.True(t, b, fmt.Sprintf("%v failed", mathFuncName))
				require.Equal(t, r, -1, fmt.Sprintf("%v failed", mathFuncName))
			case "array_positions":
				r, b := mathFunc.exec(fctx, []interface{}{nil, 1})
				require.True(t, b, fmt.Sprintf("%v failed", mathFuncName))
				require.Nil(t, r, fmt.Sprintf("%v failed", mathFuncName))
			case "array_contains", "array_contains_any":
				r, b := mathFunc.check([]interface{}{nil})
				require.True(t, b, fmt.Sprintf("%v failed", mathFuncName))
				require.False(t, r.(bool), fmt.Sprintf("%v failed", mathFuncName))
			case "array_union":
				r, b := mathFunc.exec(fctx, []interface{}{[]interface{}{1}, nil})
				require.True(t, b, fmt.Sprintf("%v failed", mathFuncName))
				require.Equal(t, r, []interface{}{1}, fmt.Sprintf("%v failed", mathFuncName))
			case "array_cardinality":
				r, b := mathFunc.check([]interface{}{nil})
				require.True(t, b, fmt.Sprintf("%v failed", mathFuncName))
				require.Equal(t, r, 0, fmt.Sprintf("%v failed", mathFuncName))
			default:
				r, b := mathFunc.check([]interface{}{nil})
				require.True(t, b, fmt.Sprintf("%v failed", mathFuncName))
				require.Nil(t, r, fmt.Sprintf("%v failed", mathFuncName))
			}
		}
	}
}

func TestArrayFuncVal(t *testing.T) {
	tests := []struct {
		name     string
		funcName string
		args     []ast.Expr
		err      error
	}{
		{
			name:     "array sort failure",
			funcName: "array_sort",
			args: []ast.Expr{
				&ast.BooleanLiteral{Val: true},
				&ast.BooleanLiteral{Val: true},
			},
			err: fmt.Errorf("Expect 1 arguments but found 2."),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, ok := builtins[tt.funcName]
			assert.True(t, ok)
			err := f.val(nil, tt.args)
			assert.Equal(t, tt.err, err)
		})
	}
}

func TestArrayNil(t *testing.T) {
	registerArrayFunc()
	tests := []struct {
		args     []interface{}
		funcName string
		result   interface{}
	}{
		{
			args: []interface{}{
				[]interface{}{1},
				nil,
				[]interface{}{2},
			},
			funcName: "array_concat",
			result:   []interface{}{1, 2},
		},
		{
			args:     []interface{}{1, nil, 2},
			funcName: "array_create",
			result:   []interface{}{1, 2},
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
				1,
			},
			funcName: "array_position",
			result:   0,
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
				0,
			},
			funcName: "element_at",
			result:   1,
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
				1,
			},
			funcName: "array_contains",
			result:   true,
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
				nil,
			},
			funcName: "array_contains",
			result:   true,
		},
		{
			args: []interface{}{
				nil,
				nil,
			},
			funcName: "array_contains",
			result:   false,
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
				2,
			},
			funcName: "array_remove",
			result:   []interface{}{1, nil},
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2, 1},
				1,
			},
			funcName: "array_last_position",
			result:   3,
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2, 1},
				[]interface{}{1},
			},
			funcName: "array_contains_any",
			result:   true,
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
				[]interface{}{1, nil, 3},
			},
			funcName: "array_intersect",
			result:   []interface{}{1, nil},
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
				[]interface{}{1, nil, 3},
			},
			funcName: "array_union",
			result:   []interface{}{1, nil, 2, 3},
		},
		{
			args: []interface{}{
				[]interface{}{1, 2},
				nil,
			},
			funcName: "array_union",
			result:   []interface{}{1, 2},
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
			},
			funcName: "array_max",
			result:   int64(2),
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
			},
			funcName: "array_min",
			result:   int64(1),
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
				[]interface{}{1, nil},
			},
			funcName: "array_except",
			result:   []interface{}{2},
		},
		{
			args: []interface{}{
				[]interface{}{1, nil, 2},
			},
			funcName: "array_cardinality",
			result:   2,
		},
		{
			args: []interface{}{
				[]interface{}{
					[]interface{}{1, nil},
					[]interface{}{2, 3},
				},
			},
			funcName: "array_flatten",
			result:   []interface{}{1, nil, 2, 3},
		},
		{
			args: []interface{}{
				[]interface{}{1, 1, true, true, nil, nil},
			},
			funcName: "array_distinct",
			result:   []interface{}{1, true, nil},
		},
		{
			args: []interface{}{
				nil, []interface{}{1},
			},
			funcName: "array_except",
			result:   nil,
		},
	}
	for _, tt := range tests {
		f, ok := builtins[tt.funcName]
		assert.True(t, ok)
		r, ok := f.exec(nil, tt.args)
		require.True(t, ok)
		require.Equal(t, tt.result, r)
	}
}

func TestArrayCompareUncomparableValue(t *testing.T) {
	contextLogger := conf.Log.WithField("rule", "testExec")
	ctx := kctx.WithValue(kctx.Background(), kctx.LoggerKey, contextLogger)
	tempStore, _ := state.CreateStore("mockRule0", def.AtMostOnce)
	fctx := kctx.NewDefaultFuncContext(ctx.WithMeta("mockRule0", "test", tempStore), 2)
	nested := []interface{}{2, 3}
	tests := []struct {
		name   string
		args   []interface{}
		result interface{}
	}{
		{ // array_position must find an array element instead of panicking
			name:   "array_position",
			args:   []interface{}{[]interface{}{1, nested}, nested},
			result: 1,
		},
		{ // array_last_position must find an array element instead of panicking
			name:   "array_last_position",
			args:   []interface{}{[]interface{}{nested, 1}, nested},
			result: 0,
		},
		{ // array_contains must find an array element instead of panicking
			name:   "array_contains",
			args:   []interface{}{[]interface{}{1, nested}, nested},
			result: true,
		},
		{ // array_contains_any must compare elements of the two arrays
			name:   "array_contains_any",
			args:   []interface{}{[]interface{}{nested}, []interface{}{[]interface{}{2, 3}}},
			result: true,
		},
		{ // array_remove must drop an array element instead of panicking
			name:   "array_remove",
			args:   []interface{}{[]interface{}{[]interface{}{1, nested}, nested}, nested},
			result: []interface{}{[]interface{}{1, nested}},
		},
		{ // array_intersect must keep array and object elements found in both arrays instead of panicking
			name: "array_intersect",
			args: []interface{}{
				[]interface{}{[]interface{}{2, 3}, map[string]interface{}{"a": 1}, 1, []interface{}{2, 3}},
				[]interface{}{nested, []interface{}{4}, map[string]interface{}{"a": 1}, nested},
			},
			result: []interface{}{nested, map[string]interface{}{"a": 1}},
		},
		{ // array_union must remove duplicated array and object elements instead of panicking
			name: "array_union",
			args: []interface{}{
				[]interface{}{nested, 1, map[string]interface{}{"a": 1}},
				[]interface{}{[]interface{}{2, 3}, map[string]interface{}{"a": 1}, 1, []interface{}{4}, []interface{}{4}},
			},
			result: []interface{}{nested, 1, map[string]interface{}{"a": 1}, []interface{}{4}},
		},
		{ // array_except must drop array and object elements of the second array instead of panicking
			name: "array_except",
			args: []interface{}{
				[]interface{}{nested, []interface{}{4}, map[string]interface{}{"a": 1}, []interface{}{4}, 2},
				[]interface{}{[]interface{}{2, 3}, map[string]interface{}{"a": 2}},
			},
			result: []interface{}{[]interface{}{4}, map[string]interface{}{"a": 1}, 2},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, ok := builtins[tt.name]
			require.True(t, ok)
			result, ok := f.exec(fctx, tt.args)
			require.True(t, ok)
			require.Equal(t, tt.result, result)
		})
	}
}

func TestArrayRemoveKeepsInput(t *testing.T) {
	contextLogger := conf.Log.WithField("rule", "testExec")
	ctx := kctx.WithValue(kctx.Background(), kctx.LoggerKey, contextLogger)
	tempStore, _ := state.CreateStore("mockRule0", def.AtMostOnce)
	fctx := kctx.NewDefaultFuncContext(ctx.WithMeta("mockRule0", "test", tempStore), 2)
	input := []interface{}{1, 2, 3, 2}
	f, ok := builtins["array_remove"]
	require.True(t, ok)
	result, ok := f.exec(fctx, []interface{}{input, 2})
	require.True(t, ok)
	require.Equal(t, []interface{}{1, 3}, result)
	// The input array may be referenced by other fields or rules, so it must not be modified
	require.Equal(t, []interface{}{1, 2, 3, 2}, input)
}

func TestArrayConcatTypedSlices(t *testing.T) {
	fe := funcExecutor{}

	keysA, ok := fe.ExecWithName([]interface{}{map[string]interface{}{"a": 1}}, nil, "keys")
	require.True(t, ok)
	keysB, ok := fe.ExecWithName([]interface{}{map[string]interface{}{"b": 2}}, nil, "keys")
	require.True(t, ok)

	var nilStrings []string
	var nilBytes []byte

	tests := []struct {
		name   string
		args   []interface{}
		want   interface{}
		wantOK bool
	}{
		{
			name:   "keys string slices",
			args:   []interface{}{keysA, keysB},
			want:   []interface{}{"a", "b"},
			wantOK: true,
		},
		{
			name:   "typed primitive slices",
			args:   []interface{}{[]string{"a", "b"}, []int{1, 2}, []int64{3}, []float64{4.5}},
			want:   []interface{}{"a", "b", 1, 2, int64(3), 4.5},
			wantOK: true,
		},
		{
			name: "map slice and interface slice",
			args: []interface{}{
				[]map[string]any{{"k": "x", "v": 1}},
				[]interface{}{"tail"},
			},
			want:   []interface{}{map[string]any{"k": "x", "v": 1}, "tail"},
			wantOK: true,
		},
		{
			name: "mixed typed untyped nil and empty slices",
			args: []interface{}{
				[]interface{}{1, nil},
				[]string{},
				nil,
				nilStrings,
				[]string{"two"},
				[]int{3},
			},
			want:   []interface{}{1, nil, "two", 3},
			wantOK: true,
		},
		{
			name:   "only empty and nil typed slices",
			args:   []interface{}{[]string{}, nilStrings, nil},
			want:   []interface{}(nil),
			wantOK: true,
		},
		{
			name:   "reject bytea slice",
			args:   []interface{}{[]byte("ab")},
			want:   errorArrayNotArrayElementError,
			wantOK: false,
		},
		{
			name:   "reject empty bytea slice",
			args:   []interface{}{[]byte{}},
			want:   errorArrayNotArrayElementError,
			wantOK: false,
		},
		{
			name:   "reject typed nil bytea slice",
			args:   []interface{}{nilBytes},
			want:   errorArrayNotArrayElementError,
			wantOK: false,
		},
		{
			name:   "reject bytea after valid slice",
			args:   []interface{}{[]string{"a"}, []byte("ab")},
			want:   errorArrayNotArrayElementError,
			wantOK: false,
		},
		{
			name:   "reject non-slice scalar",
			args:   []interface{}{[]string{"a"}, 1},
			want:   errorArrayNotArrayElementError,
			wantOK: false,
		},
		{
			name:   "reject map scalar",
			args:   []interface{}{map[string]any{"a": 1}},
			want:   errorArrayNotArrayElementError,
			wantOK: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := fe.ExecWithName(tt.args, nil, "array_concat")
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestArrayConcatKeepsInput(t *testing.T) {
	fe := funcExecutor{}
	first := make([]interface{}, 1, 3)
	first[0] = "a"

	got, ok := fe.ExecWithName([]interface{}{first, []string{"b", "c"}}, nil, "array_concat")
	require.True(t, ok)
	require.Equal(t, []interface{}{"a", "b", "c"}, got)
	require.Equal(t, []interface{}{"a", nil, nil}, first[:cap(first)])
}
