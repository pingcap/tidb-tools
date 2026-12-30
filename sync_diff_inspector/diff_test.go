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
	task := &config.TaskConfig{OutputDir: t.TempDir(), FixDir: fixDir}
	newDiff := func() *Diff {
		df := &Diff{
			upstream:     up,
			downstream:   down,
			workSource:   down,
			exportFixSQL: true,
			FixSQLDir:    fixDir,
			sqlCh:        make(chan *ChunkDML, 3),
			cp:           new(checkpoints.Checkpoint),
			report:       report.NewReport(task),
		}
		df.report.Init(tables, nil, nil)
		df.cp.Init()
		return df
	}
	consumeChunk := func(df *Diff, i int, upIDs, downIDs []string) bool {
		up.ids, down.ids = upIDs, downIDs
		id := &chunk.ChunkID{ChunkIndex: i, ChunkCnt: 3}
		return df.consume(ctx, &splitter.RangeInfo{ChunkRange: &chunk.Range{Index: id, Type: chunk.Random}})
	}
	saveAndReload := func(t *testing.T, cp *checkpoints.Checkpoint, node *checkpoints.Node, snap *report.Report) *report.Report {
		t.Helper()
		path := filepath.Join(t.TempDir(), "checkpoint.json")
		_, err := cp.SaveChunk(ctx, path, node, snap)
		require.NoError(t, err)
		loadedNode, loadedSnap, err := cp.LoadChunk(path)
		require.NoError(t, err)
		require.NotNil(t, loadedNode)
		return loadedSnap
	}

	t.Run("same table error persisted", func(t *testing.T) {
		df := newDiff()
		require.True(t, consumeChunk(df, 0, []string{"1"}, []string{"1"}))
		require.False(t, consumeChunk(df, 1, []string{"1", "invalid"}, nil))
		require.True(t, consumeChunk(df, 2, []string{"1"}, []string{"1"}))
		close(df.sqlCh)
		df.sqlWg.Add(1)
		df.writeSQLs(ctx)
		files, err := filepath.Glob(filepath.Join(fixDir, "*.sql"))
		require.NoError(t, err)
		require.Empty(t, files)

		node := df.cp.GetChunkSnapshot()
		require.NotNil(t, node)
		require.Equal(t, 2, node.GetID().ChunkIndex)
		snap, err := df.report.GetSnapshot(node.GetID(), "test", "t")
		require.NoError(t, err)

		resumed := newDiff()
		resumed.report.LoadReport(saveAndReload(t, df.cp, node, snap))
		require.Equal(t, report.Error, resumed.report.Result)
		require.ErrorContains(t, resumed.report.TableResults["test"]["t"].MeetError, "invalid numeric value")
		var buf bytes.Buffer
		require.NoError(t, resumed.report.Print(&buf))
		require.Contains(t, buf.String(), "invalid numeric value")
	})

	t.Run("parallel chunk error ahead of checkpoint", func(t *testing.T) {
		df := newDiff()
		require.True(t, consumeChunk(df, 0, []string{"1"}, []string{"1"}))
		require.False(t, consumeChunk(df, 2, []string{"1", "invalid"}, nil))
		close(df.sqlCh)
		df.sqlWg.Add(1)
		df.writeSQLs(ctx)

		node := df.cp.GetChunkSnapshot()
		require.NotNil(t, node)
		require.Equal(t, 0, node.GetID().ChunkIndex)
		snap, err := df.report.GetSnapshot(node.GetID(), "test", "t")
		require.NoError(t, err)

		resumed := newDiff()
		resumed.report.LoadReport(saveAndReload(t, df.cp, node, snap))
		require.Equal(t, report.Pass, resumed.report.Result)
		require.Nil(t, resumed.report.TableResults["test"]["t"].MeetError)
		require.True(t, resumed.report.TableResults["test"]["t"].DataEqual)
	})

	t.Run("earlier completed table error", func(t *testing.T) {
		multiTables := []*common.TableDiff{
			{Schema: "atest", Table: "t1", Info: info},
			{Schema: "test", Table: "t2", Info: info},
		}
		multiReport := report.NewReport(task)
		multiReport.Init(multiTables, nil, nil)
		multiReport.SetTableChunkError(
			"atest", "t1",
			&chunk.ChunkID{TableIndex: 0, ChunkIndex: 0, ChunkCnt: 1},
			errors.New("cannot generate repair SQL for table `atest`.`t1`: invalid numeric value"),
		)
		nodeB := &checkpoints.Node{
			State:      checkpoints.SuccessState,
			ChunkRange: &chunk.Range{Index: &chunk.ChunkID{TableIndex: 1, ChunkIndex: 0, ChunkCnt: 1}, Type: chunk.Random},
		}
		snap, err := multiReport.GetSnapshot(nodeB.GetID(), "test", "t2")
		require.NoError(t, err)

		cp := new(checkpoints.Checkpoint)
		cp.Init()
		resumed := report.NewReport(task)
		resumed.Init(multiTables, nil, nil)
		resumed.LoadReport(saveAndReload(t, cp, nodeB, snap))
		require.Equal(t, report.Error, resumed.Result)
		var buf bytes.Buffer
		require.NoError(t, resumed.Print(&buf))
		require.Contains(t, buf.String(), "`atest`.`t1`")
		require.Contains(t, buf.String(), "invalid numeric value")
	})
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
