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

func TestLengthTypedCollectionsSQL(t *testing.T) {
	require.NoError(t, function.Initialize([]binder.FactoryEntry{}))

	tests := []struct {
		name string
		sql  string
		msg  Message
		want interface{}
	}{
		{
			name: "length of keys string slice",
			sql:  "SELECT length(keys(a)) AS res FROM demo",
			msg:  Message{"a": map[string]interface{}{"alpha": 1, "beta": 2}},
			want: 2,
		},
		{
			name: "length of typed int64 slice",
			sql:  "SELECT length(nums) AS res FROM demo",
			msg:  Message{"nums": []int64{100, 200, 300}},
			want: 3,
		},
		{
			name: "length of typed map",
			sql:  "SELECT length(m) AS res FROM demo",
			msg:  Message{"m": map[string]string{"k1": "v1", "k2": "v2"}},
			want: 2,
		},
		{
			name: "length of string preserves rune count",
			sql:  "SELECT length(s) AS res FROM demo",
			msg:  Message{"s": "hello世界"},
			want: 7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := NewParser(strings.NewReader(tt.sql)).Parse()
			require.NoError(t, err)
			fv, _ := NewFunctionValuersForOp(nil)
			tuple := &Tuple{Emitter: "demo", Message: tt.msg}
			ve := &ValuerEval{Valuer: MultiValuer(tuple, fv)}
			assert.Equal(t, tt.want, ve.Eval(stmt.Fields[0].Expr))
		})
	}
}
