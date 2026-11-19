// Copyright (c) 2022-present, Shanghai Yunxi Technology Co, Ltd. All rights reserved.
//
// This software (KWDB) is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package rowexec

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"time"

	"gitee.com/kwbasedb/kwbase/pkg/kv"
	"gitee.com/kwbasedb/kwbase/pkg/sql/execinfra"
	"gitee.com/kwbasedb/kwbase/pkg/sql/execinfrapb"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgcode"
	"gitee.com/kwbasedb/kwbase/pkg/sql/pgwire/pgerror"
	"gitee.com/kwbasedb/kwbase/pkg/sql/rowcontainer"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sem/tree"
	"gitee.com/kwbasedb/kwbase/pkg/sql/sqlbase"
	"gitee.com/kwbasedb/kwbase/pkg/sql/types"
	"gitee.com/kwbasedb/kwbase/pkg/util/encoding"
	"gitee.com/kwbasedb/kwbase/pkg/util/mon"
	"gitee.com/kwbasedb/kwbase/pkg/util/tracing"
	"github.com/cockroachdb/errors"
	"github.com/opentracing/opentracing-go"
)

// tsFillProcessor consumes post-filter or final aggregate results and appends
// filled copies of the target columns. Only original non-NULL input values can
// become candidates; filled values never feed back into candidate selection.
//
// Temporal methods require input sorted by partition keys and time. NEXT uses
// descending time order; the other temporal methods use ascending time order.
// CLOSER and LINEAR buffer complete partitions in spillable containers before
// scanning them in descending time order.
type tsFillProcessor struct {
	outputRows, filledValues, partitions int64

	// Defer advancing the buffered-row iterator until the next call so that the
	// current output can safely reference its row storage.
	advanceIter bool

	execinfra.ProcessorBase
	input       execinfra.RowSource
	spec        execinfrapb.TSFillSpec
	typs        []types.T
	alloc       sqlbase.DatumAlloc
	diskMonitor *mon.BytesMonitor
	account     mon.BoundAccount
	key         sqlbase.EncDatumRow
	lastTime    time.Time
	haveTime    bool

	// Each candidate owns a (timestamp, value) pair independently of input rows.
	candidates []sqlbase.EncDatumRow
	constants  []sqlbase.EncDatum

	// The output preserves the input columns and appends one value per target.
	output      sqlbase.EncDatumRow
	rows        *rowcontainer.DiskBackedRowContainer
	streams     []*rowcontainer.DiskBackedRowContainer
	iter        rowcontainer.RowIterator
	streamIters []rowcontainer.RowIterator
	workSizes   []tsFillWorkState
	workBytes   int64

	// Retain the first row of the next partition while emitting the current one.
	pending sqlbase.EncDatumRow
	eof     bool
}

// tsFillWorkState tracks the largest interpolation workspace needed across
// gaps between consecutive original values in one column of a partition.
type tsFillWorkState struct {
	previousSize int64
	previousRow  int
	maxSize      int64
}

// validateTSFillSpec checks column identities, method-specific range constraints,
// and constant payload structure before allocating processor resources.
func validateTSFillSpec(s *execinfrapb.TSFillSpec, typs []types.T) error {
	invalid := func(format string, args ...interface{}) error {
		return pgerror.Newf(
			pgcode.InvalidParameterValue,
			"invalid TSFill specification: "+format,
			args...,
		)
	}
	if s.Method < int32(tree.ExactFill) || s.Method > int32(tree.ConstantFill) {
		return invalid("unsupported method %d", s.Method)
	}
	if s.BeforeRangeMs < 0 {
		return invalid("BeforeRangeMs must be non-negative, got %d", s.BeforeRangeMs)
	}
	if s.AfterRangeMs < 0 {
		return invalid("AfterRangeMs must be non-negative, got %d", s.AfterRangeMs)
	}
	// Partition keys and the time axis must remain unchanged by filling.
	protected := make(map[uint32]bool)
	for _, c := range s.PartitionCols {
		if int(c) >= len(typs) {
			return invalid(
				"partition column %d out of bounds for %d input columns",
				c, len(typs),
			)
		}
		if protected[c] {
			return invalid("duplicate partition column %d", c)
		}
		protected[c] = true
	}
	if s.HasTimeCol {
		if int(s.TimeCol) >= len(typs) {
			return invalid(
				"time column %d out of bounds for %d input columns",
				s.TimeCol, len(typs),
			)
		}
		f := typs[s.TimeCol].Family()
		if f != types.TimestampFamily && f != types.TimestampTZFamily {
			return invalid(
				"time column %d must have TIMESTAMP or TIMESTAMPTZ type, got %s",
				s.TimeCol, typs[s.TimeCol].SQLString(),
			)
		}
		protected[s.TimeCol] = true
	} else if !s.Aggregate &&
		s.Method >= int32(tree.PreviousFill) && s.Method <= int32(tree.LinearFill) {
		return invalid(
			"%s requires a time column for non-aggregate input",
			tree.GetFillTypeString(tree.FillType(s.Method)),
		)
	}
	seen := make(map[uint32]bool)
	for _, c := range s.Columns {
		if int(c) >= len(typs) {
			return invalid(
				"target column %d out of bounds for %d input columns",
				c, len(typs),
			)
		}
		if protected[c] {
			return invalid(
				"target column %d overlaps a partition key or time column", c,
			)
		}
		if seen[c] {
			return invalid("duplicate target column %d", c)
		}
		seen[c] = true
	}
	if s.Method == int32(tree.ConstantFill) {
		if s.Constant == nil {
			return invalid("CONSTANT requires a constant payload")
		}
		if s.Constant.SourceType == nil {
			return invalid("constant payload is missing source type")
		}
		if len(s.Constant.SourceValue) == 0 {
			return invalid("constant payload is missing source value")
		}
		if len(s.Constant.TargetValues) != len(s.Columns) {
			return invalid(
				"constant target value count %d does not match target column count %d",
				len(s.Constant.TargetValues), len(s.Columns),
			)
		}
	} else if s.Constant != nil {
		return invalid(
			"%s does not accept a constant payload",
			tree.GetFillTypeString(tree.FillType(s.Method)),
		)
	}
	if (s.Method == int32(tree.ExactFill) || s.Method == int32(tree.ConstantFill)) &&
		(s.BeforeRangeMs != 0 || s.AfterRangeMs != 0) {
		return invalid(
			"%s requires zero ranges, got BeforeRangeMs=%d, AfterRangeMs=%d",
			tree.GetFillTypeString(tree.FillType(s.Method)),
			s.BeforeRangeMs, s.AfterRangeMs,
		)
	}
	if s.Method == int32(tree.PreviousFill) && s.AfterRangeMs != 0 {
		return invalid("PREVIOUS requires AfterRangeMs to be zero, got %d", s.AfterRangeMs)
	}
	if s.Method == int32(tree.NextFill) && s.BeforeRangeMs != 0 {
		return invalid("NEXT requires BeforeRangeMs to be zero, got %d", s.BeforeRangeMs)
	}
	return nil
}

// newTSFillProcessor preserves the input schema and appends a typed result
// column for each fill target. Its monitors cover both retained state and spill.
func newTSFillProcessor(
	flow *execinfra.FlowCtx,
	id int32,
	spec *execinfrapb.TSFillSpec,
	input execinfra.RowSource,
	post *execinfrapb.PostProcessSpec,
	out execinfra.RowReceiver,
) (execinfra.RowSourcedProcessor, error) {
	if err := validateTSFillSpec(spec, input.OutputTypes()); err != nil {
		return nil, err
	}
	p := &tsFillProcessor{
		input: input,
		spec:  *spec,
		typs:  append([]types.T(nil), input.OutputTypes()...),
	}
	ctx := flow.EvalCtx.Ctx()
	if span := opentracing.SpanFromContext(ctx); span != nil && tracing.IsRecording(span) {
		p.input = newInputStatCollector(input)
		p.FinishTrace = p.outputStatsToTrace
	}
	memory := execinfra.NewLimitedMonitor(ctx, flow.EvalCtx.Mon, flow.Cfg, "tsfill-memory")
	schema := append([]types.T(nil), p.typs...)
	for _, c := range spec.Columns {
		schema = append(schema, p.typs[c])
	}
	opts := execinfra.ProcStateOpts{
		InputsToDrain: []execinfra.RowSource{input},
		TrailingMetaCallback: func(context.Context) []execinfrapb.ProducerMetadata {
			p.close()
			return nil
		},
	}
	if err := p.ProcessorBase.Init(p, post, schema, flow, id, out, memory, opts); err != nil {
		memory.Stop(ctx)
		return nil, err
	}
	p.diskMonitor = execinfra.NewMonitor(ctx, flow.Cfg.DiskMonitor, "tsfill-disk")
	p.account = memory.MakeBoundAccount()
	if err := p.initState(); err != nil {
		p.close()
		return nil, err
	}
	return p, nil
}

// directional reports whether candidate selection uses the time axis.
func (p *tsFillProcessor) directional() bool {
	return p.spec.HasTimeCol &&
		p.spec.Method >= int32(tree.PreviousFill) &&
		p.spec.Method <= int32(tree.LinearFill)
}

// bilateral reports whether candidate selection needs both temporal neighbors.
func (p *tsFillProcessor) bilateral() bool {
	return p.directional() &&
		(p.spec.Method == int32(tree.CloserFill) || p.spec.Method == int32(tree.LinearFill))
}

// initState allocates execution-local state and decodes prepared constants once.
// Bilateral methods also allocate spillable row and candidate containers.
func (p *tsFillProcessor) initState() error {
	// Account for the per-column state and iterator/container objects as well as
	// encoded values. Container contents have their own monitored accounts.
	fixed := int64((len(p.typs) + len(p.spec.Columns)*8 + 1) * 128)
	if err := p.account.Grow(p.PbCtx(), fixed); err != nil {
		return err
	}
	p.candidates = make([]sqlbase.EncDatumRow, len(p.spec.Columns))
	p.output = make(sqlbase.EncDatumRow, len(p.typs)+len(p.spec.Columns))
	p.constants = make([]sqlbase.EncDatum, len(p.spec.Columns))
	if p.spec.Method == int32(tree.ConstantFill) {
		payloadBytes := int64(len(p.spec.Constant.SourceValue))
		for _, target := range p.spec.Constant.TargetValues {
			payloadBytes += int64(len(target.Value)) + 64
		}
		if err := p.account.Grow(p.PbCtx(), payloadBytes); err != nil {
			return err
		}
		// Validate the source payload even though filling uses the preconverted
		// target values supplied by the physical planner.
		source, err := p.decodeConstant(p.spec.Constant.SourceType, p.spec.Constant.SourceValue)
		if err != nil {
			return err
		}
		p.release(&source)

		for i, c := range p.spec.Columns {
			p.constants[i] = sqlbase.EncDatum{Datum: tree.DNull}
			target := p.spec.Constant.TargetValues[i]
			if target.Column != c {
				return pgerror.New(pgcode.InvalidParameterValue, "invalid TSFill constant column")
			}
			if target.CanFill {
				r, err := p.decodeConstant(&p.typs[c], target.Value)
				if err != nil {
					return err
				}

				p.constants[i] = r[0]
			} else if len(target.Value) != 0 {
				return pgerror.New(pgcode.InvalidParameterValue, "unexpected TSFill constant payload")
			}
		}
	}
	if p.bilateral() {
		p.rows = p.container(p.typs, int(p.spec.TimeCol))
		p.streams = make([]*rowcontainer.DiskBackedRowContainer, len(p.spec.Columns))
		p.streamIters = make([]rowcontainer.RowIterator, len(p.spec.Columns))
		p.workSizes = make([]tsFillWorkState, len(p.spec.Columns))
		p.workBytes = 0
		for i, c := range p.spec.Columns {
			// LINEAR preserves nonnumeric values and leaves their NULLs unchanged.
			if p.spec.Method != int32(tree.LinearFill) || tsFillNumeric(&p.typs[c]) {
				p.streams[i] = p.container([]types.T{p.typs[p.spec.TimeCol], p.typs[c]}, 0)
			}
		}
	}
	return nil
}

// decodeConstant checks canonical VALUE encoding as well as the supplied
// schema. The generic decoder trusts its schema for several families, so a
// mismatched tag can otherwise decode successfully as an unrelated value.
func (p *tsFillProcessor) decodeConstant(
	typ *types.T, payload []byte,
) (sqlbase.EncDatumRow, error) {
	invalid := func() error {
		return pgerror.New(pgcode.InvalidParameterValue, "invalid TSFill constant encoding")
	}
	ed, rest, err := sqlbase.EncDatumFromBuffer(typ, sqlbase.DatumEncoding_VALUE, payload)
	if err != nil || len(rest) != 0 {
		return nil, invalid()
	}
	row, err := p.own(sqlbase.EncDatumRow{ed}, []types.T{*typ})
	if err != nil {
		if pgerror.GetPGCode(err) == pgcode.OutOfMemory {
			return nil, err
		}
		return nil, invalid()
	}
	if row[0].Datum == tree.DNull {
		return nil, invalid()
	}
	scratch := int64(len(payload) + 64)
	if err := p.account.Grow(p.PbCtx(), scratch); err != nil {
		return nil, err
	}
	canonical := sqlbase.DatumToEncDatum(typ, row[0].Datum)
	encoded, err := canonical.Encode(typ, &p.alloc, sqlbase.DatumEncoding_VALUE, nil)
	p.account.Shrink(p.PbCtx(), scratch)
	if err != nil || !bytes.Equal(encoded, payload) {
		return nil, invalid()
	}
	return row, nil
}

// container creates a spillable buffer ordered by descending time so that a
// single descending scan can retain future candidates while locating past values.
func (p *tsFillProcessor) container(
	typs []types.T, timeCol int,
) *rowcontainer.DiskBackedRowContainer {
	r := &rowcontainer.DiskBackedRowContainer{}
	r.Init(
		sqlbase.ColumnOrdering{{ColIdx: timeCol, Direction: encoding.Descending}},
		typs,
		p.EvalCtx,
		p.FlowCtx.Cfg.TempStorage,
		p.MemMonitor,
		p.diskMonitor,
		0,
	)
	return r
}

// own encodes into fresh bytes, then decodes from those bytes. It does not
// retain datums or encoded buffers owned by a reusable upstream row.
func (p *tsFillProcessor) own(
	row sqlbase.EncDatumRow, typs []types.T,
) (sqlbase.EncDatumRow, error) {
	ctx := p.PbCtx()
	size := int64(row.Size())*2 + int64(len(row)*64)
	if err := p.account.Grow(ctx, size); err != nil {
		return nil, err
	}
	result := make(sqlbase.EncDatumRow, len(row))
	for i := range row {
		buf, err := row[i].Encode(&typs[i], &p.alloc, sqlbase.DatumEncoding_VALUE, nil)
		if err != nil {
			p.account.Shrink(ctx, size)
			return nil, err
		}
		result[i] = sqlbase.EncDatumFromEncoded(sqlbase.DatumEncoding_VALUE, buf)
		if err := result[i].EnsureDecoded(&typs[i], &p.alloc); err != nil {
			p.account.Shrink(ctx, size)
			return nil, err
		}
	}
	actual := int64(result.Size())
	if err := p.account.Grow(ctx, actual); err != nil {
		p.account.Shrink(ctx, size)
		return nil, err
	}
	p.account.Shrink(ctx, size)
	return result, nil
}

// release returns an owned row's retained bytes to the processor account.
func (p *tsFillProcessor) release(row *sqlbase.EncDatumRow) {
	if *row != nil {
		p.account.Shrink(p.PbCtx(), int64((*row).Size()))
		*row = nil
	}
}

// clearCandidates drops owned candidate rows at a partition boundary.
func (p *tsFillProcessor) clearCandidates() {
	for i := range p.candidates {
		p.release(&p.candidates[i])
	}
}

// time decodes the time-axis column of row.
func (p *tsFillProcessor) time(row sqlbase.EncDatumRow, col uint32) (time.Time, error) {
	if err := row[col].EnsureDecoded(&p.typs[col], &p.alloc); err != nil {
		return time.Time{}, err
	}
	return tsFillTimestamp(row[col].Datum)
}

// tsFillTimestamp accepts only non-NULL timestamp datums on the time axis.
func tsFillTimestamp(d tree.Datum) (time.Time, error) {
	switch t := d.(type) {
	case *tree.DTimestamp:
		return t.Time, nil
	case *tree.DTimestampTZ:
		return t.Time, nil
	}
	return time.Time{}, errors.AssertionFailedf("TSFill received a NULL or invalid time axis")
}

// comparePartition compares the row's partition keys with the retained key.
// A missing key marks the first row; a negative result violates input ordering.
func (p *tsFillProcessor) comparePartition(row sqlbase.EncDatumRow) (int, error) {
	if p.key == nil {
		return 1, nil
	}
	for _, c := range p.spec.PartitionCols {
		n, err := row[c].Compare(&p.typs[c], &p.alloc, p.EvalCtx, &p.key[c])
		if err != nil || n != 0 {
			return n, err
		}
	}
	return 0, nil
}

// setKey owns only the partition-key values and resets per-partition time checks.
func (p *tsFillProcessor) setKey(row sqlbase.EncDatumRow) error {
	keys := make(sqlbase.EncDatumRow, len(p.typs))
	for i := range keys {
		keys[i].Datum = tree.DNull
	}
	for _, c := range p.spec.PartitionCols {
		keys[c] = row[c]
	}
	r, err := p.own(keys, p.typs)
	if err != nil {
		return err
	}
	p.release(&p.key)
	p.key = r
	p.haveTime = false
	p.partitions++
	return nil
}

// checkTime enforces strictly monotonic timestamps within each partition.
// NEXT consumes descending timestamps; all other temporal methods ascend.
func (p *tsFillProcessor) checkTime(row sqlbase.EncDatumRow) error {
	t, err := p.time(row, p.spec.TimeCol)
	if err != nil {
		return err
	}
	if p.haveTime {
		if t.Equal(p.lastTime) {
			return pgerror.New(
				pgcode.FeatureNotSupported,
				"FILL does not support duplicate timestamps in a partition",
			)
		}
		reverse := p.spec.Method == int32(tree.NextFill)
		if t.Before(p.lastTime) != reverse {
			return errors.AssertionFailedf("TSFill input is not sorted by time")
		}
	}
	p.lastTime = t
	p.haveTime = true
	return nil
}

// updateCandidate retains an independent copy of an original timestamp/value
// pair because the upstream source or container may reuse its row storage.
func (p *tsFillProcessor) updateCandidate(i int, row sqlbase.EncDatumRow) error {
	c := p.spec.Columns[i]
	r, err := p.own(
		sqlbase.EncDatumRow{row[p.spec.TimeCol], row[c]},
		[]types.T{p.typs[p.spec.TimeCol], p.typs[c]},
	)
	if err != nil {
		return err
	}
	p.release(&p.candidates[i])
	p.candidates[i] = r
	return nil
}

// candidateValue applies an inclusive distance bound in milliseconds; zero
// means unbounded. A missing or out-of-range candidate yields SQL NULL.
func (p *tsFillProcessor) candidateValue(
	r sqlbase.EncDatumRow, t time.Time, limit int64,
) (tree.Datum, *bigTimeDistance, error) {
	if r == nil {
		return tree.DNull, nil, nil
	}
	when, err := tsFillTimestamp(r[0].Datum)
	if err != nil {
		return nil, nil, err
	}
	distance := tsFillDistance(t, when)
	if !distance.within(limit) {
		return tree.DNull, nil, nil
	}
	return r[1].Datum, distance, nil
}

// Start implements execinfra.RowSource.
func (p *tsFillProcessor) Start(ctx context.Context) context.Context {
	p.input.Start(ctx)
	return p.StartInternal(ctx, "tsfill")
}

// Next implements execinfra.RowSource, forwarding metadata and applying output
// post-processing after filling. Cancellation and errors enter the drain state.
func (p *tsFillProcessor) Next() (sqlbase.EncDatumRow, *execinfrapb.ProducerMetadata) {
	for p.State == execinfra.StateRunning {
		if err := p.PbCtx().Err(); err != nil {
			p.MoveToDraining(err)
			break
		}
		var row sqlbase.EncDatumRow
		var meta *execinfrapb.ProducerMetadata
		var err error
		if p.bilateral() {
			row, meta, err = p.nextBilateral()
		} else {
			row, meta = p.input.Next()
			if row != nil {
				err = p.fillRow(row)
			}
		}
		if meta != nil {
			if meta.Err != nil {
				p.MoveToDraining(nil)
			}
			return nil, meta
		}
		if err != nil {
			p.MoveToDraining(err)
			break
		}
		if row == nil {
			p.MoveToDraining(nil)
			break
		}
		if result := p.ProcessRowHelper(p.output); result != nil {
			p.outputRows++
			return result, nil
		}
	}
	return nil, p.DrainHelper()
}

// fillRow handles methods that do not require partition buffering. Candidate
// updates use only original non-NULL values, so filling never propagates itself.
func (p *tsFillProcessor) fillRow(row sqlbase.EncDatumRow) error {
	var t time.Time
	if p.directional() {
		cmp, err := p.comparePartition(row)
		if err != nil {
			return err
		}
		if cmp < 0 {
			return errors.AssertionFailedf("TSFill input partitions are not sorted")
		}
		if cmp != 0 {
			p.clearCandidates()
			if err := p.setKey(row); err != nil {
				return err
			}
		}
		if err := p.checkTime(row); err != nil {
			return err
		}
		t = p.lastTime
	}
	copy(p.output, row)
	for i, c := range p.spec.Columns {
		if err := row[c].EnsureDecoded(&p.typs[c], &p.alloc); err != nil {
			return err
		}
		value := row[c].Datum
		if value == tree.DNull {
			if p.spec.Method == int32(tree.ConstantFill) {
				value = p.constants[i].Datum
			} else if p.directional() {
				limit := p.spec.BeforeRangeMs
				if p.spec.Method == int32(tree.NextFill) {
					limit = p.spec.AfterRangeMs
				}
				var err error
				value, _, err = p.candidateValue(p.candidates[i], t, limit)
				if err != nil {
					return err
				}
			}
		} else if p.directional() {
			if err := p.updateCandidate(i, row); err != nil {
				return err
			}
		}
		if row[c].Datum == tree.DNull && value != tree.DNull {
			p.filledValues++
		}
		p.output[len(p.typs)+i] = sqlbase.EncDatum{Datum: value}
	}
	return nil
}

// nextBilateral gathers one partition and scans its original rows and per-column
// candidates in descending time order. Each iterator advances monotonically;
// the first row of the next partition is retained in pending until needed.
func (p *tsFillProcessor) nextBilateral() (
	sqlbase.EncDatumRow,
	*execinfrapb.ProducerMetadata,
	error,
) {
	for {
		if p.iter != nil {
			if p.advanceIter {
				p.iter.Next()
				p.advanceIter = false
			}
			valid, err := p.iter.Valid()
			if err != nil {
				return nil, nil, err
			}
			if valid {
				row, err := p.iter.Row()
				if err != nil {
					return nil, nil, err
				}
				err = p.fillBilateralRow(row)
				p.advanceIter = true
				return row, nil, err
			}
			p.iter.Close()
			p.iter = nil
			for i, it := range p.streamIters {
				if it != nil {
					it.Close()
					p.streamIters[i] = nil
				}
			}
			p.clearCandidates()
			p.release(&p.key)
			p.account.Shrink(p.PbCtx(), p.workBytes)
			p.workBytes = 0
			for i := range p.workSizes {
				p.workSizes[i] = tsFillWorkState{}
			}
			if err := p.rows.UnsafeReset(p.PbCtx()); err != nil {
				return nil, nil, err
			}
			for _, r := range p.streams {
				if r != nil {
					if err := r.UnsafeReset(p.PbCtx()); err != nil {
						return nil, nil, err
					}
				}
			}
		}
		if p.eof && p.pending == nil {
			return nil, nil, nil
		}
		for {
			if err := p.PbCtx().Err(); err != nil {
				return nil, nil, err
			}
			var row sqlbase.EncDatumRow
			if p.pending != nil {
				row = p.pending
			} else {
				var meta *execinfrapb.ProducerMetadata
				row, meta = p.input.Next()
				if meta != nil {
					return nil, meta, nil
				}
			}
			if row == nil {
				p.eof = true
				break
			}
			cmp, err := p.comparePartition(row)
			if err != nil {
				return nil, nil, err
			}
			if cmp < 0 {
				return nil, nil, errors.AssertionFailedf("TSFill input partitions are not sorted")
			}
			if p.key != nil && cmp != 0 {
				// The upstream source may reuse this row while the completed
				// partition is being emitted, so retain an owned copy.
				p.pending, err = p.own(row, p.typs)
				if err != nil {
					return nil, nil, err
				}
				break
			}
			if p.key == nil {
				if err := p.setKey(row); err != nil {
					return nil, nil, err
				}
			}
			if err := p.checkTime(row); err != nil {
				return nil, nil, err
			}
			if err := p.rows.AddRow(p.PbCtx(), row); err != nil {
				return nil, nil, err
			}
			for i, c := range p.spec.Columns {
				if p.streams[i] == nil {
					continue
				}
				if err := row[c].EnsureDecoded(&p.typs[c], &p.alloc); err != nil {
					return nil, nil, err
				}
				if row[c].Datum != tree.DNull {
					if p.spec.Method == int32(tree.LinearFill) {
						// Half of a self-pair's estimate retains this endpoint's share
						// without retaining the input datum. Only gaps between consecutive
						// original values can require interpolation.
						work := tsFillWorkSize(row[c].Datum, row[c].Datum) / 2
						state := &p.workSizes[i]
						if state.previousSize != 0 && p.rows.Len() > state.previousRow+1 &&
							state.previousSize+work > state.maxSize {
							state.maxSize = state.previousSize + work
						}
						state.previousSize = work
						state.previousRow = p.rows.Len()
					}
					if err := p.streams[i].AddRow(
						p.PbCtx(), sqlbase.EncDatumRow{row[p.spec.TimeCol], row[c]},
					); err != nil {
						return nil, nil, err
					}
				}
			}
			if p.pending != nil {
				p.release(&p.pending)
			}
		}
		if p.key == nil {
			return nil, nil, nil
		}
		if p.spec.Method == int32(tree.LinearFill) {
			if err := p.reserveInterpolationWork(); err != nil {
				return nil, nil, err
			}
		}
		// Finalize spill decisions before opening iterators over row storage.
		p.rows.Sort(p.PbCtx())
		p.iter = p.rows.NewIterator(p.PbCtx())
		p.iter.Rewind()
		for i, r := range p.streams {
			if r != nil {
				r.Sort(p.PbCtx())
				it := r.NewIterator(p.PbCtx())
				it.Rewind()
				p.streamIters[i] = it
			}
		}
	}
}

// reserveInterpolationWork reserves one reusable workspace for the partition.
// Columns are evaluated sequentially, so the largest requirement is sufficient.
// Spill before creating iterators: spilling clears the memory containers and
// would invalidate any iterators already reading them.
func (p *tsFillProcessor) reserveInterpolationWork() error {
	var work int64
	for _, state := range p.workSizes {
		if state.maxSize > work {
			work = state.maxSize
		}
	}
	if work == 0 {
		return nil
	}
	ctx := p.PbCtx()
	err := p.account.Grow(ctx, work)
	if sqlbase.IsOutOfMemoryError(err) {
		containers := append([]*rowcontainer.DiskBackedRowContainer{p.rows}, p.streams...)
		for _, r := range containers {
			if r == nil || r.UsingDisk() {
				continue
			}
			if spillErr := r.SpillToDisk(ctx); spillErr != nil {
				return spillErr
			}
			err = p.account.Grow(ctx, work)
			if !sqlbase.IsOutOfMemoryError(err) {
				break
			}
		}
	}
	if err != nil {
		return err
	}
	p.workBytes = work
	return nil
}

// fillBilateralRow appends CLOSER or LINEAR results while scanning backwards.
// Retained candidates provide future endpoints; each column iterator advances
// to the nearest original non-NULL value strictly before the current timestamp.
func (p *tsFillProcessor) fillBilateralRow(row sqlbase.EncDatumRow) error {
	t, err := p.time(row, p.spec.TimeCol)
	if err != nil {
		return err
	}
	copy(p.output, row)
	for i, c := range p.spec.Columns {
		if err := row[c].EnsureDecoded(&p.typs[c], &p.alloc); err != nil {
			return err
		}
		value := row[c].Datum
		if value != tree.DNull {
			if err := p.updateCandidate(i, row); err != nil {
				return err
			}
		} else if it := p.streamIters[i]; it != nil {
			var past sqlbase.EncDatumRow
			for {
				valid, err := it.Valid()
				if err != nil {
					return err
				}
				if !valid {
					break
				}
				r, err := it.Row()
				if err != nil {
					return err
				}
				if err := r[0].EnsureDecoded(&p.typs[p.spec.TimeCol], &p.alloc); err != nil {
					return err
				}
				when, err := tsFillTimestamp(r[0].Datum)
				if err != nil {
					return err
				}
				if when.Before(t) {
					if err := r[1].EnsureDecoded(&p.typs[c], &p.alloc); err != nil {
						return err
					}
					past = r
					break
				}
				it.Next()
			}
			left, ld, err := p.candidateValue(past, t, p.spec.BeforeRangeMs)
			if err != nil {
				return err
			}
			right, rd, err := p.candidateValue(p.candidates[i], t, p.spec.AfterRangeMs)
			if err != nil {
				return err
			}
			// CLOSER prefers the earlier value on equal distances. LINEAR
			// requires valid endpoints on both sides and never extrapolates.
			if p.spec.Method == int32(tree.CloserFill) {
				if left != tree.DNull && (right == tree.DNull || ld.Cmp(rd) <= 0) {
					value = left
				} else {
					value = right
				}
			} else if left != tree.DNull && right != tree.DNull {
				value, err = tsFillInterpolate(&p.typs[c], left, right, ld, rd)
				if err != nil {
					return err
				}
			}
		}
		if row[c].Datum == tree.DNull && value != tree.DNull {
			p.filledValues++
		}
		p.output[len(p.typs)+i] = sqlbase.EncDatum{Datum: value}
	}
	return nil
}

// close releases resources once through ProcessorBase's close guard.
func (p *tsFillProcessor) close() {
	if !p.InternalClose() {
		return
	}
	// Close iterators before their backing containers and stop monitors only
	// after every monitored account has been released.
	p.releaseState()
}

// releaseState releases only TSFill-owned resources. Procedure reinitialization
// must not signal ConsumerClosed to an input that is about to be started.
func (p *tsFillProcessor) releaseState() {
	if p.iter != nil {
		p.iter.Close()
		p.iter = nil
	}
	for _, it := range p.streamIters {
		if it != nil {
			it.Close()
		}
	}
	if p.rows != nil {
		p.rows.Close(p.PbCtx())
		p.rows = nil
	}
	for _, r := range p.streams {
		if r != nil {
			r.Close(p.PbCtx())
		}
	}
	p.account.Close(p.PbCtx())
	p.MemMonitor.Stop(p.PbCtx())
	p.diskMonitor.Stop(p.PbCtx())
	p.streamIters, p.streams, p.workSizes = nil, nil, nil
	p.key, p.pending, p.candidates = nil, nil, nil
	p.constants, p.output = nil, nil
	p.alloc = sqlbase.DatumAlloc{}
	p.workBytes = 0
}

// ConsumerClosed implements execinfra.RowSource.
func (p *tsFillProcessor) ConsumerClosed() {
	p.close()
}

// InitProcessorProcedure rebinds the transaction and recreates execution-local
// resources for another procedure invocation. No candidate, buffered row, or
// trace counter from the previous invocation may be reused.
func (p *tsFillProcessor) InitProcessorProcedure(txn *kv.Txn) {
	if !p.EvalCtx.IsProcedure {
		return
	}
	if !p.Closed {
		p.releaseState()
	}
	p.FlowCtx.Txn = txn
	p.ResetForProcedure([]execinfra.RowSource{p.input})
	p.input.InitProcessorProcedure(txn)
	if collector, ok := p.input.(*inputStatCollector); ok {
		collector.InputStats = InputStats{}
	}
	p.MemMonitor.Start(p.PbCtx(), p.FlowCtx.EvalCtx.Mon, mon.BoundAccount{})
	p.diskMonitor.Start(p.PbCtx(), p.FlowCtx.Cfg.DiskMonitor, mon.BoundAccount{})
	p.account = p.MemMonitor.MakeBoundAccount()
	p.eof = false
	p.advanceIter = false
	p.outputRows = 0
	p.filledValues = 0
	p.partitions = 0
	p.haveTime = false
	if err := p.initState(); err != nil {
		p.MoveToDraining(err)
	}
}

// outputStatsToTrace records execution counters and resource peaks on the
// processor span. A spill in either the row buffer or any per-column candidate
// stream marks the processor as spilled.
func (p *tsFillProcessor) outputStatsToTrace() {
	span := opentracing.SpanFromContext(p.PbCtx())
	if span == nil {
		return
	}
	input, _ := getInputStats(p.FlowCtx, p.input)
	spilled := p.rows != nil && p.rows.Spilled()
	for _, r := range p.streams {
		spilled = spilled || r != nil && r.Spilled()
	}
	tracing.SetSpanStats(span, &TSFillStats{
		InputStats:       input,
		OutputRows:       p.outputRows,
		FilledValues:     p.filledValues,
		Partitions:       p.partitions,
		MaxAllocatedMem:  p.MemMonitor.MaximumBytes(),
		MaxAllocatedDisk: p.diskMonitor.MaximumBytes(),
		Spilled:          spilled,
	})
}

// Stats implements tracing.SpanStats. Resource sizes are reported as raw byte
// counts so trace consumers can parse them without unit conversion.
func (s *TSFillStats) Stats() map[string]string {
	m := s.InputStats.Stats("tsfill.")
	m["tsfill.output_rows"] = strconv.FormatInt(s.OutputRows, 10)
	m["tsfill.filled_values"] = strconv.FormatInt(s.FilledValues, 10)
	m["tsfill.partitions"] = strconv.FormatInt(s.Partitions, 10)
	m["tsfill.max_memory"] = strconv.FormatInt(s.MaxAllocatedMem, 10)
	m["tsfill.max_disk"] = strconv.FormatInt(s.MaxAllocatedDisk, 10)
	m["tsfill.spilled"] = strconv.FormatBool(s.Spilled)
	return m
}

// TsStats implements tracing.SpanStats. TSFill reports row-processor statistics
// and does not produce time-series engine statistics keyed by processor ID.
func (*TSFillStats) TsStats() map[int32]map[string]string {
	return nil
}

// GetSpanStatsType implements tracing.SpanStats and selects row-processor
// statistics rather than time-series engine statistics.
func (*TSFillStats) GetSpanStatsType() int {
	return tracing.SpanStatsTypeDefault
}

// StatsForQueryPlan implements execinfrapb.DistSQLSpanStats. Input statistics
// precede the fill counters and resource usage in the query plan display.
func (s *TSFillStats) StatsForQueryPlan() []string {
	return append(
		s.InputStats.StatsForQueryPlan(""),
		fmt.Sprintf(
			"filled values: %d, output rows: %d, partitions: %d",
			s.FilledValues, s.OutputRows, s.Partitions,
		),
		fmt.Sprintf(
			"max memory: %d, max disk: %d, spilled: %t",
			s.MaxAllocatedMem, s.MaxAllocatedDisk, s.Spilled,
		),
	)
}

// TsStatsForQueryPlan implements execinfrapb.DistSQLSpanStats. TSFill's plan
// statistics are supplied by StatsForQueryPlan, with no time-series engine data.
func (*TSFillStats) TsStatsForQueryPlan() map[int32][]string {
	return nil
}
