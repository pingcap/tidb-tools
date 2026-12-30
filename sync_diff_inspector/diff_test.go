// Copyright 2024 PingCAP, Inc.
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

package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pingcap/tidb-tools/pkg/dbutil"
	"github.com/pingcap/tidb-tools/sync_diff_inspector/checkpoints"
	"github.com/pingcap/tidb-tools/sync_diff_inspector/chunk"
	"github.com/pingcap/tidb-tools/sync_diff_inspector/config"
	"github.com/pingcap/tidb-tools/sync_diff_inspector/report"
	"github.com/pingcap/tidb-tools/sync_diff_inspector/source"
	"github.com/pingcap/tidb-tools/sync_diff_inspector/source/common"
	"github.com/pingcap/tidb-tools/sync_diff_inspector/splitter"
	"github.com/pingcap/tidb-tools/sync_diff_inspector/utils"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestGetSnapshot(t *testing.T) {
	cases := []struct {
		latestSnapshot []string
		snapshot       string
		expected       string
		snapshotRows   string
	}{
		{
			latestSnapshot: []string{},
			snapshot:       "1",
			expected:       "1",
		},
		{
			latestSnapshot: []string{"2"},
			snapshot:       "",
			expected:       "2",
		},
		{
			latestSnapshot: []string{"0"},
			snapshot:       "3",
			expected:       "3",
		},
		{
			latestSnapshot: []string{"4"},
			snapshot:       "0",
			expected:       "0",
		},
		{
			latestSnapshot: []string{"5"},
			snapshot:       "6",
			expected:       "5",
		},
		{
			latestSnapshot: []string{"7"},
			snapshot:       "6",
			expected:       "6",
		},
		{
			// 2017-10-07 16:45:26
			latestSnapshot: []string{"395146933305344000"},
			snapshot:       "2017-10-08 16:45:26",
			expected:       "395146933305344000",
			snapshotRows:   "1507452326",
		},
		{
			// 2017-10-07 16:45:26
			latestSnapshot: []string{"395146933305344000"},
			snapshot:       "2017-10-06 16:45:26",
			expected:       "2017-10-06 16:45:26",
			snapshotRows:   "1507279526",
		},
		{
			latestSnapshot: []string{"1"},
			snapshot:       "2017-10-06 16:45:26",
			expected:       "1",
			snapshotRows:   "1507279526",
		},
		{
			latestSnapshot: []string{"395146933305344000"},
			snapshot:       "1",
			expected:       "1",
		},
		{
			// 2090-11-19 22:07:45
			latestSnapshot: []string{"1000022649077760000"},
			snapshot:       "2090-11-18 22:07:45",
			expected:       "2090-11-18 22:07:45",
			snapshotRows:   "3814697265",
		},
	}

	conn, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer conn.Close()

	for i, cs := range cases {
		if len(cs.snapshotRows) > 0 {
			dataRows := sqlmock.NewRows([]string{""}).AddRow(cs.snapshotRows)
			mock.ExpectQuery("SELECT unix_timestamp(?)").WillReturnRows(dataRows)
		}
		val := GetSnapshot(cs.latestSnapshot, cs.snapshot, conn)
		require.Equal(t, cs.expected, val, "case %d", i)
	}

}

func TestSQLCommentKeepsMetadataInert(t *testing.T) {
	sql := sqlComment("table: test\r\n; DROP DATABASE prod;\n/*! SELECT 1 */") + "SELECT 1;"
	stmts, _, err := parser.New().ParseSQL(sql)
	require.NoError(t, err)
	require.Len(t, stmts, 1)
	_, ok := stmts[0].(*ast.SelectStmt)
	require.True(t, ok)
	require.True(t, strings.HasPrefix(sql, "-- table:"))
}

type diffTestSource struct {
	source.Source
	tables []*common.TableDiff
	ids    []string
}

func (s *diffTestSource) GetTables() []*common.TableDiff { return s.tables }
func (s *diffTestSource) GetCountAndMd5(context.Context, *splitter.RangeInfo) *source.ChecksumInfo {
	return &source.ChecksumInfo{Count: int64(len(s.ids))}
}
func (s *diffTestSource) GetRowsIterator(context.Context, *splitter.RangeInfo) (source.RowDataIterator, error) {
	rows := idIterator(s.ids)
	return &rows, nil
}
func (s *diffTestSource) GenerateFixSQL(_ source.DMLType, up, _ map[string]*dbutil.ColumnData, i int) string {
	return utils.GenerateReplaceDML(up, s.tables[i].Info, s.tables[i].Schema)
}

type idIterator []string

func (r *idIterator) Close() {}
func (r *idIterator) Next() (map[string]*dbutil.ColumnData, error) {
	if len(*r) == 0 {
		return nil, nil
	}
	id := (*r)[0]
	*r = (*r)[1:]
	return map[string]*dbutil.ColumnData{"id": {Data: []byte(id)}}, nil
}

func TestCompareRowsFixSQL(t *testing.T) {
	info, err := dbutil.GetTableInfoBySQL("CREATE TABLE t (id INT PRIMARY KEY)", parser.New())
	require.NoError(t, err)
	tables := []*common.TableDiff{{Schema: "test", Table: "t", Info: info}}
	down := &diffTestSource{tables: tables}
	df := &Diff{
		upstream:     &diffTestSource{tables: tables, ids: []string{"1", "invalid"}},
		downstream:   down,
		workSource:   down,
		exportFixSQL: true,
	}
	r := &splitter.RangeInfo{ChunkRange: &chunk.Range{Index: &chunk.ChunkID{ChunkIndex: 3}}}

	dml := new(ChunkDML)
	equal, err := df.compareRows(context.Background(), r, dml)
	require.False(t, equal)
	require.ErrorContains(t, err, "invalid numeric value")
	require.ErrorContains(t, err, "`test`.`t`")
	require.Empty(t, dml.sqls)

	df.exportFixSQL = false
	dml = new(ChunkDML)
	equal, err = df.compareRows(context.Background(), r, dml)
	require.NoError(t, err)
	require.False(t, equal)
	require.Empty(t, dml.sqls)
	require.Equal(t, 2, dml.rowAdd)
}

func TestResumePreservesFailedRepair(t *testing.T) {
	ctx := context.Background()
	info, err := dbutil.GetTableInfoBySQL("CREATE TABLE t (id INT PRIMARY KEY)", parser.New())
	require.NoError(t, err)
	tables := []*common.TableDiff{{Schema: "test", Table: "t", Info: info}}
	up, down := &diffTestSource{tables: tables}, &diffTestSource{tables: tables}
	fixDir := t.TempDir()
	path := filepath.Join(t.TempDir(), "checkpoint.json")
	task := &config.TaskConfig{OutputDir: t.TempDir(), FixDir: fixDir}
	newDiff := func() *Diff {
		df := &Diff{
			upstream: up, downstream: down, workSource: down, exportFixSQL: true,
			FixSQLDir: fixDir,
			sqlCh:     make(chan *ChunkDML, 3), cp: new(checkpoints.Checkpoint), report: report.NewReport(task),
		}
		df.report.Init(tables, nil, nil)
		df.cp.Init()
		return df
	}
	consume := func(df *Diff, i int) bool {
		up.ids = []string{"1"}
		down.ids = []string{"1"}
		if i == 1 {
			up.ids = []string{"1", "invalid"}
			down.ids = nil
		}
		id := &chunk.ChunkID{ChunkIndex: i, ChunkCnt: 3}
		return df.consume(ctx, &splitter.RangeInfo{ChunkRange: &chunk.Range{Index: id, Type: chunk.Random}})
	}

	df := newDiff()
	require.True(t, consume(df, 0))
	require.False(t, consume(df, 1))
	require.True(t, consume(df, 2))
	close(df.sqlCh)
	df.sqlWg.Add(1)
	df.writeSQLs(ctx)
	files, err := filepath.Glob(filepath.Join(fixDir, "*.sql"))
	require.NoError(t, err)
	require.Empty(t, files)

	// Checkpoint advances past the errored chunk without leaving a heap gap.
	node := df.cp.GetChunkSnapshot()
	require.NotNil(t, node)
	require.Equal(t, 2, node.GetID().ChunkIndex)
	snapshot, err := df.report.GetSnapshot(node.GetID(), "test", "t")
	require.NoError(t, err)
	_, err = df.cp.SaveChunk(ctx, path, node, snapshot)
	require.NoError(t, err)

	resumed := newDiff()
	node, snapshot, err = resumed.cp.LoadChunk(path)
	require.NoError(t, err)
	require.NotNil(t, node)
	resumed.report.LoadReport(snapshot)
	require.Equal(t, report.Error, resumed.report.Result)
	require.ErrorContains(t, resumed.report.TableResults["test"]["t"].MeetError, "invalid numeric value")
	var buf bytes.Buffer
	require.NoError(t, resumed.report.Print(&buf))
	require.Contains(t, buf.String(), "invalid numeric value")

	// A parallel chunk error ahead of the contiguous checkpoint must not leak into the snapshot.
	df2 := newDiff()
	require.True(t, consume(df2, 0))
	up.ids, down.ids = []string{"1", "invalid"}, nil
	require.False(t, df2.consume(ctx, &splitter.RangeInfo{
		ChunkRange: &chunk.Range{Index: &chunk.ChunkID{ChunkIndex: 2, ChunkCnt: 3}, Type: chunk.Random},
	}))
	close(df2.sqlCh)
	df2.sqlWg.Add(1)
	df2.writeSQLs(ctx)
	node = df2.cp.GetChunkSnapshot()
	require.NotNil(t, node)
	require.Equal(t, 0, node.GetID().ChunkIndex)
	snapshot, err = df2.report.GetSnapshot(node.GetID(), "test", "t")
	require.NoError(t, err)
	path2 := filepath.Join(t.TempDir(), "checkpoint2.json")
	_, err = df2.cp.SaveChunk(ctx, path2, node, snapshot)
	require.NoError(t, err)
	resumed2 := newDiff()
	_, snapshot, err = resumed2.cp.LoadChunk(path2)
	require.NoError(t, err)
	resumed2.report.LoadReport(snapshot)
	require.Equal(t, report.Pass, resumed2.report.Result)
	require.Nil(t, resumed2.report.TableResults["test"]["t"].MeetError)
	require.True(t, resumed2.report.TableResults["test"]["t"].DataEqual)

	// An error on an earlier completed table (alphabetically before targetID) must retain its cause.
	multiTables := []*common.TableDiff{
		{Schema: "atest", Table: "t1", Info: info},
		{Schema: "test", Table: "t2", Info: info},
	}
	multiReport := report.NewReport(task)
	multiReport.Init(multiTables, nil, nil)
	multiReport.SetTableChunkError("atest", "t1", &chunk.ChunkID{TableIndex: 0, ChunkIndex: 0, ChunkCnt: 1},
		errors.New("cannot generate repair SQL for table `atest`.`t1`: invalid numeric value"))
	nodeB := &checkpoints.Node{
		State:      checkpoints.SuccessState,
		ChunkRange: &chunk.Range{Index: &chunk.ChunkID{TableIndex: 1, ChunkIndex: 0, ChunkCnt: 1}, Type: chunk.Random},
	}
	snapshot, err = multiReport.GetSnapshot(nodeB.GetID(), "test", "t2")
	require.NoError(t, err)
	path3 := filepath.Join(t.TempDir(), "checkpoint3.json")
	cp3 := new(checkpoints.Checkpoint)
	cp3.Init()
	_, err = cp3.SaveChunk(ctx, path3, nodeB, snapshot)
	require.NoError(t, err)
	_, snapshot, err = cp3.LoadChunk(path3)
	require.NoError(t, err)
	resumedMulti := report.NewReport(task)
	resumedMulti.Init(multiTables, nil, nil)
	resumedMulti.LoadReport(snapshot)
	require.Equal(t, report.Error, resumedMulti.Result)
	buf.Reset()
	require.NoError(t, resumedMulti.Print(&buf))
	require.Contains(t, buf.String(), "`atest`.`t1`")
	require.Contains(t, buf.String(), "invalid numeric value")
}

func TestWriteSQLsEscapesPathSeparators(t *testing.T) {
	fixDir := filepath.Join(t.TempDir(), "fix-sql")
	require.NoError(t, os.Mkdir(fixDir, 0o700))
	cp := new(checkpoints.Checkpoint)
	cp.Init()
	df := &Diff{
		FixSQLDir: fixDir,
		downstream: &diffTestSource{tables: []*common.TableDiff{
			{Schema: "../%2Fschema", Table: `..\table`},
		}},
		sqlCh: make(chan *ChunkDML, 1),
		cp:    cp,
	}
	df.sqlCh <- &ChunkDML{
		node: &checkpoints.Node{ChunkRange: &chunk.Range{Index: &chunk.ChunkID{}}},
		sqls: []string{"REPLACE INTO t VALUES (1);"},
	}
	close(df.sqlCh)
	df.sqlWg.Add(1)
	df.writeSQLs(context.Background())

	entries, err := os.ReadDir(fixDir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "..%2F%252Fschema:..%5Ctable:0:0-0:0.sql", entries[0].Name())
}
