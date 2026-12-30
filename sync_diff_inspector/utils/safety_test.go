// Copyright 2021 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package utils

import (
	"testing"

	"github.com/pingcap/tidb-tools/pkg/dbutil"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
)

func TestFixSQLAnnotationCannotEndComment(t *testing.T) {
	table, err := dbutil.GetTableInfoBySQL("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(1000))", parser.New())
	require.NoError(t, err)
	for _, payload := range []string{"x/*/; SELECT 42; */*", "/*/", "*/*", "/*/*/", "*/*/*", "x*/; DROP DATABASE prod; /*", "x\n*/; DROP DATABASE prod; /*", "/*! DROP DATABASE prod */", `x\'; DROP DATABASE prod; -- `} {
		t.Run(payload, func(t *testing.T) {
			source := map[string]*dbutil.ColumnData{"id": {Data: []byte("1")}, "v": {Data: []byte(payload)}}
			target := map[string]*dbutil.ColumnData{"id": {Data: []byte("1")}, "v": {Data: []byte("old")}}
			for _, reverse := range []bool{false, true} {
				if reverse {
					source, target = target, source
				}
				sql := GenerateReplaceDMLWithAnnotation(source, target, table, "test")
				stmts, _, err := parser.New().ParseSQL(sql)
				require.NoError(t, err, sql)
				require.Len(t, stmts, 1, sql)
				insert, ok := stmts[0].(*ast.InsertStmt)
				require.True(t, ok, sql)
				require.True(t, insert.IsReplace)
				value, ok := insert.Lists[0][1].(ast.ValueExpr)
				require.True(t, ok)
				require.Equal(t, string(source["v"].Data), value.GetString())
			}
		})
	}
}

func TestRepairNumericValues(t *testing.T) {
	for _, tc := range []struct{ typ, valid, invalid string }{
		{"BIGINT UNSIGNED", "18446744073709551615", "1.2"},
		{"YEAR", "2024", "2024x"},
		{"DECIMAL(40,10)", "-123456789012345678901234567890.1234567890", "1.2.3"},
		{"DECIMAL(2,1)", ".5", "."},
		{"DECIMAL(2,1)", "-.5", "-."},
		{"DOUBLE", ".5e2", ".e2"},
		{"DOUBLE", "-1.25e+10", "NaN"},
		{"FLOAT", "0.5", "1e"},
	} {
		t.Run(tc.typ, func(t *testing.T) {
			table, err := dbutil.GetTableInfoBySQL("CREATE TABLE t (n "+tc.typ+")", parser.New())
			require.NoError(t, err)
			row := map[string]*dbutil.ColumnData{"n": {Data: []byte(tc.valid)}}
			other := map[string]*dbutil.ColumnData{"n": {Data: []byte("0")}}
			require.Contains(t, GenerateReplaceDML(row, table, "test"), "VALUES ("+tc.valid+")")
			require.Contains(t, GenerateReplaceDMLWithAnnotation(row, other, table, "test"), "VALUES ("+tc.valid+")")
			require.Contains(t, GenerateDeleteDML(row, table, "test"), " = "+tc.valid+" LIMIT")
			row["n"].Data = []byte(tc.invalid)
			require.Empty(t, GenerateReplaceDML(row, table, "test"))
			require.Empty(t, GenerateReplaceDMLWithAnnotation(row, other, table, "test"))
			require.Empty(t, GenerateDeleteDML(row, table, "test"))
			require.Empty(t, GenerateReplaceDMLWithAnnotation(other, row, table, "test"))
		})
	}
}
