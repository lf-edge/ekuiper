// Copyright 2022-2025 EMQ Technologies Co., Ltd.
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

package xsql

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lf-edge/ekuiper/v2/internal/binder"
	"github.com/lf-edge/ekuiper/v2/internal/binder/function"
	"github.com/lf-edge/ekuiper/v2/pkg/ast"
)

func TestInvoke(t *testing.T) {
	err := function.Initialize([]binder.FactoryEntry{})
	if err != nil {
		t.Error(err)
		return
	}
	err = validateFuncs("sum", []ast.Expr{})
	assert.Error(t, err)
	assert.EqualError(t, err, "Expect 1 arguments but found 0.")
	err = validateFuncs("window_start", []ast.Expr{})
	if err != nil {
		t.Error(err)
	}
}

func TestArrayConcatTypedSlicesSQL(t *testing.T) {
	require.NoError(t, function.Initialize([]binder.FactoryEntry{}))

	tests := []struct {
		name    string
		sql     string
		msg     Message
		want    interface{}
		wantErr string
	}{
		{
			name: "concat keys of two objects",
			sql:  "SELECT array_concat(keys(a), keys(b)) AS res FROM demo",
			msg: Message{
				"a": map[string]interface{}{"k1": 1},
				"b": map[string]interface{}{"k2": 2},
			},
			want: []interface{}{"k1", "k2"},
		},
		{
			name: "concat typed slices with null",
			sql:  "SELECT array_concat(a, b, missing) AS res FROM demo",
			msg: Message{
				"a": []int64{1, 2},
				"b": []string{"x"},
			},
			want: []interface{}{int64(1), int64(2), "x"},
		},
		{
			name: "reject bytea argument",
			sql:  `SELECT array_concat(cast("ab", "bytea"), a) AS res FROM demo`,
			msg: Message{
				"a": []int64{1},
			},
			wantErr: "array elements should be array",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := NewParser(strings.NewReader(tt.sql)).Parse()
			require.NoError(t, err)
			fv, _ := NewFunctionValuersForOp(nil)
			tuple := &Tuple{Emitter: "demo", Message: tt.msg}
			ve := &ValuerEval{Valuer: MultiValuer(tuple, fv)}
			got := ve.Eval(stmt.Fields[0].Expr)
			if tt.wantErr != "" {
				errVal, ok := got.(error)
				require.True(t, ok, "expected error, got %T(%v)", got, got)
				assert.Contains(t, errVal.Error(), tt.wantErr)
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}
}
