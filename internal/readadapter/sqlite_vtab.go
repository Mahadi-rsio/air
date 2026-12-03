package readadapter

/*
#cgo LDFLAGS: -lsqlite3
#include <sqlite3.h>
#include <stdlib.h>
#include <string.h>

enum {
	AIR_CELL_NULL    = 0,
	AIR_CELL_INT64   = 1,
	AIR_CELL_FLOAT64 = 2,
	AIR_CELL_TEXT    = 3,
	AIR_CELL_BLOB    = 4
};

typedef struct {
	unsigned char kind;
	int len;
	sqlite3_int64 i64; // also stores arena offset for TEXT/BLOB
	double f64;
} air_c_cell;

typedef struct {
	sqlite3_vtab base;
	unsigned long long go_id;
} air_pg_vtab;

typedef struct {
	sqlite3_vtab_cursor base;
	unsigned long long go_id;
	int eof;
	int num_cols;
	int batch_idx;
	int batch_len;
	sqlite3_int64 rowid;
	air_c_cell *cells;
	size_t cells_cap;
	char *arena;
	size_t arena_cap;
} air_pg_cursor;

extern int goAirPGConnect(sqlite3 *db, int argc, char **argv, unsigned long long *out_id, char **out_ddl);
extern void goAirPGBestIndexCost(unsigned long long vtab_id, char *idx_str, double *out_cost, sqlite3_int64 *out_rows, int *out_order_consumed, int *out_idx_num);
extern int goAirPGOpen(unsigned long long vtab_id, unsigned long long *out_cursor_id);
extern int goAirPGClose(unsigned long long cursor_id);
extern int goAirPGFilter(unsigned long long cursor_id, air_pg_cursor *c, int idx_num, char *idx_str, int argc, sqlite3_value **argv);
extern int goAirPGNextBatch(unsigned long long cursor_id, air_pg_cursor *c);

static int air_pg_cursor_prepare(air_pg_cursor *c, int num_rows, int num_cols, size_t arena_bytes) {
	if (num_rows <= 0 || num_cols <= 0) {
		c->eof = 1;
		c->batch_idx = 0;
		c->batch_len = 0;
		c->num_cols = num_cols;
		return SQLITE_OK;
	}
	size_t need_cells = (size_t)num_rows * (size_t)num_cols;
	if (need_cells > c->cells_cap) {
		size_t new_cap = c->cells_cap > 0 ? c->cells_cap * 2 : 64;
		if (new_cap < need_cells) {
			new_cap = need_cells;
		}
		air_c_cell *p = (air_c_cell *)realloc(c->cells, new_cap * sizeof(air_c_cell));
		if (p == NULL) {
			return SQLITE_NOMEM;
		}
		c->cells = p;
		c->cells_cap = new_cap;
	}
	if (arena_bytes > c->arena_cap) {
		size_t new_cap = c->arena_cap > 0 ? c->arena_cap * 2 : 4096;
		if (new_cap < arena_bytes) {
			new_cap = arena_bytes;
		}
		char *a = (char *)realloc(c->arena, new_cap);
		if (a == NULL) {
			return SQLITE_NOMEM;
		}
		c->arena = a;
		c->arena_cap = new_cap;
	}
	c->eof = 0;
	c->num_cols = num_cols;
	c->batch_idx = 0;
	c->batch_len = num_rows;
	return SQLITE_OK;
}

static int air_pg_connect(
	sqlite3 *db,
	void *pAux,
	int argc,
	const char *const *argv,
	sqlite3_vtab **ppVtab,
	char **pzErr
) {
	(void)pAux;
	unsigned long long go_id = 0;
	char *ddl = NULL;
	int rc = goAirPGConnect(db, argc, (char **)argv, &go_id, &ddl);
	if (rc != SQLITE_OK) {
		if (ddl != NULL) {
			*pzErr = sqlite3_mprintf("%s", ddl);
			free(ddl);
		}
		return rc;
	}
	rc = sqlite3_declare_vtab(db, ddl);
	free(ddl);
	if (rc != SQLITE_OK) {
		return rc;
	}
	air_pg_vtab *v = (air_pg_vtab *)sqlite3_malloc(sizeof(air_pg_vtab));
	if (v == NULL) {
		return SQLITE_NOMEM;
	}
	memset(v, 0, sizeof(air_pg_vtab));
	v->go_id = go_id;
	*ppVtab = &v->base;
	return SQLITE_OK;
}

static int air_pg_best_index(sqlite3_vtab *pVtab, sqlite3_index_info *pIdxInfo) {
	air_pg_vtab *v = (air_pg_vtab *)pVtab;
	int arg_idx = 1;

	sqlite3_str *str = sqlite3_str_new(NULL);
	sqlite3_str_appendf(str, "%llx|", (unsigned long long)pIdxInfo->colUsed);

	for (int i = 0; i < pIdxInfo->nConstraint; i++) {
		if (!pIdxInfo->aConstraint[i].usable || pIdxInfo->aConstraint[i].iColumn < 0) {
			continue;
		}
		unsigned char op = pIdxInfo->aConstraint[i].op;
		int needs_arg = 0;
		switch (op) {
			case SQLITE_INDEX_CONSTRAINT_EQ:
			case SQLITE_INDEX_CONSTRAINT_NE:
			case SQLITE_INDEX_CONSTRAINT_GT:
			case SQLITE_INDEX_CONSTRAINT_LE:
			case SQLITE_INDEX_CONSTRAINT_LT:
			case SQLITE_INDEX_CONSTRAINT_GE:
				needs_arg = 1;
				break;
			case SQLITE_INDEX_CONSTRAINT_ISNULL:
			case SQLITE_INDEX_CONSTRAINT_ISNOTNULL:
				needs_arg = 0;
				break;
			default:
				continue;
		}
		if (needs_arg) {
			pIdxInfo->aConstraintUsage[i].argvIndex = arg_idx++;
		}
		pIdxInfo->aConstraintUsage[i].omit = 0;
		sqlite3_str_appendf(str, "%d:%d,", pIdxInfo->aConstraint[i].iColumn, (int)op);
	}

	sqlite3_str_appendall(str, "|");
	for (int i = 0; i < pIdxInfo->nOrderBy; i++) {
		if (pIdxInfo->aOrderBy[i].iColumn < 0) {
			continue;
		}
		sqlite3_str_appendf(str, "%d:%d,", pIdxInfo->aOrderBy[i].iColumn, (int)pIdxInfo->aOrderBy[i].desc);
	}

	char *encoded = sqlite3_str_finish(str);
	if (encoded == NULL) {
		return SQLITE_NOMEM;
	}
	pIdxInfo->idxStr = encoded;
	pIdxInfo->needToFreeIdxStr = 1;

	double cost = 10000.0;
	sqlite3_int64 rows = 10000;
	int order_consumed = 0;
	int idx_num = 0;
	goAirPGBestIndexCost(v != NULL ? v->go_id : 0, encoded, &cost, &rows, &order_consumed, &idx_num);
	pIdxInfo->estimatedCost = cost;
	pIdxInfo->estimatedRows = rows;
	pIdxInfo->orderByConsumed = order_consumed;
	pIdxInfo->idxNum = idx_num;
	return SQLITE_OK;
}

static int air_pg_disconnect(sqlite3_vtab *pVtab) {
	sqlite3_free(pVtab);
	return SQLITE_OK;
}

static int air_pg_open(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor) {
	air_pg_vtab *v = (air_pg_vtab *)pVtab;
	unsigned long long cid = 0;
	int rc = goAirPGOpen(v->go_id, &cid);
	if (rc != SQLITE_OK) {
		return rc;
	}
	air_pg_cursor *c = (air_pg_cursor *)sqlite3_malloc(sizeof(air_pg_cursor));
	if (c == NULL) {
		goAirPGClose(cid);
		return SQLITE_NOMEM;
	}
	memset(c, 0, sizeof(air_pg_cursor));
	c->go_id = cid;
	c->eof = 1;
	*ppCursor = &c->base;
	return SQLITE_OK;
}

static int air_pg_close(sqlite3_vtab_cursor *pCur) {
	air_pg_cursor *c = (air_pg_cursor *)pCur;
	goAirPGClose(c->go_id);
	if (c->cells != NULL) {
		free(c->cells);
		c->cells = NULL;
	}
	if (c->arena != NULL) {
		free(c->arena);
		c->arena = NULL;
	}
	sqlite3_free(c);
	return SQLITE_OK;
}

static int air_pg_filter(
	sqlite3_vtab_cursor *pCur,
	int idxNum,
	const char *idxStr,
	int argc,
	sqlite3_value **argv
) {
	air_pg_cursor *c = (air_pg_cursor *)pCur;
	c->eof = 1;
	c->batch_idx = 0;
	c->batch_len = 0;
	c->rowid = 0;
	return goAirPGFilter(c->go_id, c, idxNum, (char *)idxStr, argc, argv);
}

static int air_pg_next(sqlite3_vtab_cursor *pCur) {
	air_pg_cursor *c = (air_pg_cursor *)pCur;
	if (c->eof) {
		return SQLITE_OK;
	}
	c->batch_idx++;
	if (c->batch_idx < c->batch_len) {
		c->rowid++;
		return SQLITE_OK;
	}
	return goAirPGNextBatch(c->go_id, c);
}

static int air_pg_eof(sqlite3_vtab_cursor *pCur) {
	air_pg_cursor *c = (air_pg_cursor *)pCur;
	return c->eof;
}

static int air_pg_column(sqlite3_vtab_cursor *pCur, sqlite3_context *ctx, int i) {
	air_pg_cursor *c = (air_pg_cursor *)pCur;
	if (c->eof || c->batch_idx >= c->batch_len || i < 0 || i >= c->num_cols) {
		sqlite3_result_null(ctx);
		return SQLITE_OK;
	}
	const air_c_cell *cell = &c->cells[(size_t)c->batch_idx * (size_t)c->num_cols + (size_t)i];
	switch (cell->kind) {
		case AIR_CELL_INT64:
			sqlite3_result_int64(ctx, cell->i64);
			break;
		case AIR_CELL_FLOAT64:
			sqlite3_result_double(ctx, cell->f64);
			break;
		case AIR_CELL_TEXT:
			if (cell->len == 0) {
				sqlite3_result_text(ctx, "", 0, SQLITE_STATIC);
			} else {
				sqlite3_result_text(ctx, c->arena + (size_t)cell->i64, cell->len, SQLITE_TRANSIENT);
			}
			break;
		case AIR_CELL_BLOB:
			if (cell->len == 0) {
				sqlite3_result_blob(ctx, "", 0, SQLITE_STATIC);
			} else {
				sqlite3_result_blob(ctx, c->arena + (size_t)cell->i64, cell->len, SQLITE_TRANSIENT);
			}
			break;
		default:
			sqlite3_result_null(ctx);
			break;
	}
	return SQLITE_OK;
}

static int air_pg_rowid(sqlite3_vtab_cursor *pCur, sqlite3_int64 *pRowid) {
	air_pg_cursor *c = (air_pg_cursor *)pCur;
	*pRowid = c->rowid;
	return SQLITE_OK;
}

static sqlite3_module air_pg_module = {
	0,                  // iVersion
	air_pg_connect,     // xCreate
	air_pg_connect,     // xConnect
	air_pg_best_index,  // xBestIndex
	air_pg_disconnect,  // xDisconnect
	air_pg_disconnect,  // xDestroy
	air_pg_open,        // xOpen
	air_pg_close,       // xClose
	air_pg_filter,      // xFilter
	air_pg_next,        // xNext
	air_pg_eof,         // xEof
	air_pg_column,      // xColumn
	air_pg_rowid,       // xRowid
	NULL,               // xUpdate (read-only!)
	NULL,               // xBegin
	NULL,               // xSync
	NULL,               // xCommit
	NULL,               // xRollback
	NULL,               // xFindFunction
	NULL,               // xRename
	NULL,               // xSavepoint
	NULL,               // xRelease
	NULL,               // xRollbackTo
	NULL,               // xShadowName
};

static int air_register_pg_vtab_module(sqlite3 *db) {
	return sqlite3_create_module_v2(db, "air_pg", &air_pg_module, NULL, NULL);
}

extern int goPGNumericCmp(void *arg, int lenA, void *a, int lenB, void *b);
extern int goPGInetCmp(void *arg, int lenA, void *a, int lenB, void *b);

static int air_pg_numeric_cmp(void *arg, int lenA, const void *a, int lenB, const void *b) {
	return goPGNumericCmp(arg, lenA, (void *)a, lenB, (void *)b);
}

static int air_pg_inet_cmp(void *arg, int lenA, const void *a, int lenB, const void *b) {
	return goPGInetCmp(arg, lenA, (void *)a, lenB, (void *)b);
}

static int air_register_pg_collations(sqlite3 *db) {
	int rc = sqlite3_create_collation_v2(db, "PG_NUMERIC", SQLITE_UTF8, NULL, air_pg_numeric_cmp, NULL);
	if (rc != SQLITE_OK) return rc;
	return sqlite3_create_collation_v2(db, "PG_INET", SQLITE_UTF8, NULL, air_pg_inet_cmp, NULL);
}
*/
import "C"

import (
	"context"
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

const (
	sqliteConstraintEQ        = int(C.SQLITE_INDEX_CONSTRAINT_EQ)
	sqliteConstraintNE        = int(C.SQLITE_INDEX_CONSTRAINT_NE)
	sqliteConstraintGT        = int(C.SQLITE_INDEX_CONSTRAINT_GT)
	sqliteConstraintLE        = int(C.SQLITE_INDEX_CONSTRAINT_LE)
	sqliteConstraintLT        = int(C.SQLITE_INDEX_CONSTRAINT_LT)
	sqliteConstraintGE        = int(C.SQLITE_INDEX_CONSTRAINT_GE)
	sqliteConstraintISNULL    = int(C.SQLITE_INDEX_CONSTRAINT_ISNULL)
	sqliteConstraintISNOTNULL = int(C.SQLITE_INDEX_CONSTRAINT_ISNOTNULL)

	sqliteTypeInteger = int(C.SQLITE_INTEGER)
	sqliteTypeFloat   = int(C.SQLITE_FLOAT)
	sqliteTypeText    = int(C.SQLITE_TEXT)
	sqliteTypeBlob    = int(C.SQLITE_BLOB)
	sqliteTypeNull    = int(C.SQLITE_NULL)
)

type pgVTabSpec struct {
	ID          uint64
	db          unsafe.Pointer // *C.sqlite3
	TenantID    string
	Generation  string
	Table       DiscoveredTable
	AllCols     []ColumnType         // includes dropped columns for heap offset alignment
	MissingCols []MissingColumnValue // aligned with AllCols for attmissingval fast defaults
	EnumCols    []map[uint32]string  // non-nil if table has enum columns
	VisibleIdx  []int                // maps SQLite column index -> index in AllCols
	IndexPlans  []btreeIndexPlan
	Adapter     *Adapter
	CLOG        *CLOGResolver
	Optimizer   *QueryOptimizer
	Adaptive    *AdaptiveTracker
}

type vtabFilter struct {
	allColIdx int
	colType   ColumnType
	op        int
	valType   int // C.SQLITE_INTEGER, C.SQLITE_FLOAT, C.SQLITE_TEXT, C.SQLITE_BLOB, C.SQLITE_NULL
	intVal    int64
	floatVal  float64
	strVal    string
}

type pgVTabCursor struct {
	spec          *pgVTabSpec
	ctx           context.Context
	snap          *ReadSnapshot
	ownsSnap      bool
	rel           *RelationHandle
	toastRel      *RelationHandle
	toastFn       TOASTResolverFunc
	nblocks       uint32
	nextBlock     uint32
	indexScanDone bool
	neededCols    []bool
	filterCols    []bool
	filters       []vtabFilter
	rowStride     int
	rows          []HeapVal
	numRows       int
	rowBuf        []HeapVal
	lpBuf         []LinePointer
	pageRowIdx    int
	rowid         int64
	eof           bool
	estRows       int64
	actualRows    uint64
	startPages    uint64
	startTime     time.Time
	parallelIter  *parallelScanIter
	pageBatchPtr  *[]byte
	prefetchStart uint32
	prefetchCount uint32
	budget        *QueryMemoryBudget
	batchMemBytes int64
}

type queryExecContext struct {
	ctx      context.Context
	snap     *ReadSnapshot
	lastErr  error
	lastPlan *PlanDecision
}

var (
	vtabNextID   atomic.Uint64
	cursorNextID atomic.Uint64

	vtabMu   sync.RWMutex
	vtabMap  = make(map[uint64]*pgVTabSpec)

	cursorMu  sync.RWMutex
	cursorMap = make(map[uint64]*pgVTabCursor)

	activeQueryMu  sync.RWMutex
	activeQueryMap = make(map[unsafe.Pointer]*queryExecContext)

	vtabPagesRead     atomic.Uint64
	vtabTuplesDecoded atomic.Uint64
	vtabColsDecoded   atomic.Uint64
	vtabRowsMatched   atomic.Uint64

	seqPageBatchPool = sync.Pool{
		New: func() any {
			b := make([]byte, 16*PGPageSize)
			return &b
		},
	}
)

// VTabStats returns cumulative virtual table scan, decode, and match counters.
func VTabStats() (pagesRead, tuplesDecoded, colsDecoded, rowsMatched uint64) {
	return vtabPagesRead.Load(), vtabTuplesDecoded.Load(), vtabColsDecoded.Load(), vtabRowsMatched.Load()
}

func setActiveQueryContext(db unsafe.Pointer, qctx *queryExecContext) {
	if db == nil {
		return
	}
	activeQueryMu.Lock()
	activeQueryMap[db] = qctx
	activeQueryMu.Unlock()
}

func clearActiveQueryContext(db unsafe.Pointer) {
	if db == nil {
		return
	}
	activeQueryMu.Lock()
	delete(activeQueryMap, db)
	activeQueryMu.Unlock()
}

func getActiveQueryContext(db unsafe.Pointer) *queryExecContext {
	if db == nil {
		return nil
	}
	activeQueryMu.RLock()
	qctx := activeQueryMap[db]
	activeQueryMu.RUnlock()
	return qctx
}

// RegisterAirPGModule registers the read-only "air_pg" SQLite virtual table module
// on this SQLiteConn.
func (c *SQLiteConn) RegisterAirPGModule() error {
	c.lockUninterruptible()
	defer c.unlock()
	if c.db == nil {
		return fmt.Errorf("sqlite connection closed")
	}
	rc := C.air_register_pg_vtab_module(c.db)
	if rc != C.SQLITE_OK {
		return fmt.Errorf("sqlite3_create_module_v2(air_pg): rc=%d %s", int(rc), C.GoString(C.sqlite3_errmsg(c.db)))
	}
	return nil
}

func (c *SQLiteConn) registerPGCollations() error {
	c.lockUninterruptible()
	defer c.unlock()
	if c.db == nil {
		return fmt.Errorf("sqlite connection closed")
	}
	rc := C.air_register_pg_collations(c.db)
	if rc != C.SQLITE_OK {
		return fmt.Errorf("air_register_pg_collations: rc=%d %s", int(rc), C.GoString(C.sqlite3_errmsg(c.db)))
	}
	return nil
}

//export goPGNumericCmp
func goPGNumericCmp(_ unsafe.Pointer, lenA C.int, a unsafe.Pointer, lenB C.int, b unsafe.Pointer) C.int {
	sa := C.GoStringN((*C.char)(a), lenA)
	sb := C.GoStringN((*C.char)(b), lenB)
	return C.int(ComparePGNumeric(sa, sb))
}

//export goPGInetCmp
func goPGInetCmp(_ unsafe.Pointer, lenA C.int, a unsafe.Pointer, lenB C.int, b unsafe.Pointer) C.int {
	sa := C.GoStringN((*C.char)(a), lenA)
	sb := C.GoStringN((*C.char)(b), lenB)
	return C.int(ComparePGInet(sa, sb))
}

// RegisterNativeTable registers a discovered PostgreSQL table as a read-only
// SQLite virtual table backed by AIR's Pageserver via adapter and clog.
// Returns the registered vtab spec ID (call UnregisterNativeTable on cleanup).
func (c *SQLiteConn) RegisterNativeTable(tenantID, generation string, tbl DiscoveredTable, adapter *Adapter, clog *CLOGResolver) (uint64, error) {
	return c.RegisterNativeTableWithOptimizer(tenantID, generation, tbl, adapter, clog, nil, nil)
}

// RegisterNativeTableWithOptimizer registers a discovered PostgreSQL table as a
// read-only SQLite virtual table wired to AIR's cost-based QueryOptimizer and AdaptiveTracker.
func (c *SQLiteConn) RegisterNativeTableWithOptimizer(
	tenantID, generation string,
	tbl DiscoveredTable,
	adapter *Adapter,
	clog *CLOGResolver,
	optimizer *QueryOptimizer,
	adaptive *AdaptiveTracker,
) (uint64, error) {
	allCols := make([]ColumnType, len(tbl.Columns))
	missingCols := make([]MissingColumnValue, len(tbl.Columns))
	var visibleIdx []int
	for i, col := range tbl.Columns {
		allCols[i] = col.ColType
		if col.HasMissing {
			missingCols[i] = MissingColumnValue{
				HasMissing:  true,
				Unsupported: col.UnsupportedMissing,
				Val:         col.MissingVal,
			}
		}
		if !col.IsDropped {
			visibleIdx = append(visibleIdx, i)
		}
	}
	if len(visibleIdx) == 0 {
		return 0, fmt.Errorf("readadapter: table %q has no visible columns", tbl.Name)
	}
	var enumCols []map[uint32]string
	for i, col := range tbl.Columns {
		if len(col.EnumLabels) > 0 {
			if enumCols == nil {
				enumCols = make([]map[uint32]string, len(tbl.Columns))
			}
			enumCols[i] = col.EnumLabels
		}
	}
	if optimizer == nil {
		optimizer = NewQueryOptimizer(DefaultCostModelConfig(), nil, adaptive, nil)
	}

	id := vtabNextID.Add(1)
	spec := &pgVTabSpec{
		ID:          id,
		db:          unsafe.Pointer(c.db),
		TenantID:    tenantID,
		Generation:  generation,
		Table:       tbl,
		AllCols:     allCols,
		MissingCols: missingCols,
		EnumCols:    enumCols,
		VisibleIdx:  visibleIdx,
		IndexPlans:  buildTableIndexPlans(tbl, allCols, visibleIdx),
		Adapter:     adapter,
		CLOG:        clog,
		Optimizer:   optimizer,
		Adaptive:    adaptive,
	}
	vtabMu.Lock()
	vtabMap[id] = spec
	vtabMu.Unlock()

	quotedName := quoteSQLiteIdent(tbl.Name)
	ddl := fmt.Sprintf("DROP TABLE IF EXISTS %s; CREATE VIRTUAL TABLE %s USING air_pg(%d);", quotedName, quotedName, id)
	if err := c.Exec(ddl); err != nil {
		UnregisterNativeTable(id)
		return 0, fmt.Errorf("register native virtual table %s: %w", tbl.Name, err)
	}
	return id, nil
}

func quoteSQLiteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// UnregisterNativeTable removes a previously registered virtual table spec.
func UnregisterNativeTable(id uint64) {
	vtabMu.Lock()
	delete(vtabMap, id)
	vtabMu.Unlock()
}

//export goAirPGConnect
func goAirPGConnect(_ *C.sqlite3, argc C.int, argv **C.char, outID *C.ulonglong, outDDL **C.char) C.int {
	if int(argc) < 4 {
		*outDDL = C.CString("air_pg requires vtab spec id argument")
		return C.SQLITE_ERROR
	}
	argSlice := unsafe.Slice(argv, int(argc))
	idStr := strings.TrimSpace(C.GoString(argSlice[3]))
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		*outDDL = C.CString("invalid air_pg spec id")
		return C.SQLITE_ERROR
	}

	vtabMu.RLock()
	spec, ok := vtabMap[id]
	vtabMu.RUnlock()
	if !ok {
		*outDDL = C.CString("unknown air_pg spec id")
		return C.SQLITE_ERROR
	}

	var cols []string
	for _, idx := range spec.VisibleIdx {
		col := spec.Table.Columns[idx]
		cols = append(cols, fmt.Sprintf("%s %s", quoteSQLiteIdent(col.Name), col.SQLiteType))
	}
	ddl := fmt.Sprintf("CREATE TABLE x(%s)", strings.Join(cols, ", "))
	*outID = C.ulonglong(id)
	*outDDL = C.CString(ddl)
	return C.SQLITE_OK
}

//export goAirPGBestIndexCost
func goAirPGBestIndexCost(
	vtabID C.ulonglong,
	idxStr *C.char,
	outCost *C.double,
	outRows *C.sqlite3_int64,
	outOrderConsumed *C.int,
	outIdxNum *C.int,
) {
	*outCost = 10000.0
	*outRows = 10000
	*outOrderConsumed = 0
	*outIdxNum = 0
	if idxStr == nil {
		return
	}
	encoded := C.GoString(idxStr)
	parts := strings.SplitN(encoded, "|", 3)

	vtabMu.RLock()
	spec := vtabMap[uint64(vtabID)]
	vtabMu.RUnlock()
	if spec == nil {
		return
	}

	neededCols := len(spec.AllCols)
	var neededAllCols []int
	if len(parts) >= 1 && parts[0] != "" {
		if colUsed, err := strconv.ParseUint(parts[0], 16, 64); err == nil {
			if (colUsed >> 63) == 0 {
				cnt := bits.OnesCount64(colUsed)
				if cnt > 0 && cnt < neededCols {
					neededCols = cnt
				}
				if colUsed != 0 {
					for bit := 0; bit < len(spec.AllCols) && bit < 63; bit++ {
						if (colUsed & (1 << uint(bit))) != 0 {
							neededAllCols = append(neededAllCols, bit)
						}
					}
				}
			}
		}
	}

	var constraints []FilterConstraint
	if len(parts) >= 2 && parts[1] != "" {
		for _, token := range strings.Split(parts[1], ",") {
			if token == "" {
				continue
			}
			colonIdx := strings.IndexByte(token, ':')
			if colonIdx < 0 {
				continue
			}
			vIdx, err1 := strconv.Atoi(token[:colonIdx])
			op, err2 := strconv.Atoi(token[colonIdx+1:])
			if err1 != nil || err2 != nil || vIdx < 0 || vIdx >= len(spec.VisibleIdx) {
				continue
			}
			allIdx := spec.VisibleIdx[vIdx]
			var attNum int16
			if allIdx < len(spec.Table.Columns) {
				attNum = spec.Table.Columns[allIdx].AttNum
			}
			constraints = append(constraints, FilterConstraint{
				AllColIdx: allIdx,
				AttNum:    attNum,
				Op:        op,
			})
		}
	}

	var orderBy []OrderBySpec
	if len(parts) >= 3 && parts[2] != "" {
		for _, token := range strings.Split(parts[2], ",") {
			if token == "" {
				continue
			}
			colonIdx := strings.IndexByte(token, ':')
			if colonIdx < 0 {
				continue
			}
			vIdx, err1 := strconv.Atoi(token[:colonIdx])
			descInt, err2 := strconv.Atoi(token[colonIdx+1:])
			if err1 != nil || err2 != nil || vIdx < 0 || vIdx >= len(spec.VisibleIdx) {
				continue
			}
			orderBy = append(orderBy, OrderBySpec{
				AllColIdx: spec.VisibleIdx[vIdx],
				Desc:      descInt != 0,
			})
		}
	}

	opt := spec.Optimizer
	if opt == nil {
		opt = NewQueryOptimizer(DefaultCostModelConfig(), nil, spec.Adaptive, nil)
	}
	dec := opt.ChooseBestPlanWithNeededCols(
		spec.Table,
		spec.IndexPlans,
		spec.AllCols,
		constraints,
		orderBy,
		neededCols,
		neededAllCols,
		0,
		spec.TenantID,
		spec.Generation,
	)

	if qctx := getActiveQueryContext(spec.db); qctx != nil {
		decCopy := dec
		qctx.lastPlan = &decCopy
	}

	*outCost = C.double(dec.Selected.EstimatedCost)
	estRows := dec.Selected.EstimatedRows
	if estRows < 1 {
		estRows = 1
	}
	*outRows = C.sqlite3_int64(estRows)
	if dec.Selected.OrderByConsumed {
		*outOrderConsumed = 1
	}
	if dec.Selected.IndexPlanIdx >= 0 {
		*outIdxNum = C.int(dec.Selected.IndexPlanIdx + 1)
	} else {
		*outIdxNum = 0
	}
}

//export goAirPGOpen
func goAirPGOpen(vtabID C.ulonglong, outCursorID *C.ulonglong) C.int {
	vtabMu.RLock()
	spec, ok := vtabMap[uint64(vtabID)]
	vtabMu.RUnlock()
	if !ok {
		return C.SQLITE_ERROR
	}
	cid := cursorNextID.Add(1)
	cur := &pgVTabCursor{
		spec: spec,
		eof:  true,
	}
	cur.toastFn = cur.resolveTOASTPointer
	cursorMu.Lock()
	cursorMap[cid] = cur
	cursorMu.Unlock()
	*outCursorID = C.ulonglong(cid)
	return C.SQLITE_OK
}

func (cur *pgVTabCursor) resetResources() {
	if cur.parallelIter != nil {
		cur.parallelIter.Close()
		cur.parallelIter = nil
	}
	if cur.toastRel != nil {
		_ = cur.spec.Adapter.CloseRelation(cur.toastRel)
		cur.toastRel = nil
	}
	if cur.rel != nil {
		_ = cur.spec.Adapter.CloseRelation(cur.rel)
		cur.rel = nil
	}
	if cur.snap != nil {
		if cur.ownsSnap {
			_ = cur.spec.Adapter.ReleaseSnapshot(cur.snap)
		}
		cur.snap = nil
		cur.ownsSnap = false
	}
	cur.releaseBatchMemory()
	cur.budget = nil
	cur.ctx = nil
	cur.indexScanDone = false
	cur.neededCols = cur.neededCols[:0]
	cur.filters = cur.filters[:0]
	clear(cur.rows)
	if cap(cur.rows) > 4096 {
		cur.rows = nil
	} else {
		cur.rows = cur.rows[:0]
	}
	clear(cur.rowBuf)
	cur.numRows = 0
	cur.pageRowIdx = 0
	cur.prefetchStart = 0
	cur.prefetchCount = 0
	if cur.pageBatchPtr != nil {
		seqPageBatchPool.Put(cur.pageBatchPtr)
		cur.pageBatchPtr = nil
	}
}

func (cur *pgVTabCursor) releaseBatchMemory() {
	if cur.budget != nil && cur.batchMemBytes > 0 {
		cur.budget.ReleaseBytes(cur.batchMemBytes)
		cur.batchMemBytes = 0
	}
}

//export goAirPGClose
func goAirPGClose(cursorID C.ulonglong) C.int {
	cursorMu.Lock()
	cur, ok := cursorMap[uint64(cursorID)]
	delete(cursorMap, uint64(cursorID))
	cursorMu.Unlock()
	if ok && cur != nil {
		if cur.spec != nil && cur.spec.Adaptive != nil && !cur.startTime.IsZero() {
			pagesDelta := vtabPagesRead.Load() - cur.startPages
			execNs := uint64(time.Since(cur.startTime).Nanoseconds())
			var l1Hits, l2Hits uint64
			if cur.spec.Optimizer != nil && cur.spec.Optimizer.cache != nil {
				cs := cur.spec.Optimizer.cache.Stats()
				if cs.L1Hits+cs.L1Misses > 0 {
					l1Hits = (pagesDelta * cs.L1Hits) / (cs.L1Hits + cs.L1Misses)
				}
				if cs.L2Hits+cs.L2Misses > 0 {
					l2Hits = (pagesDelta * cs.L2Hits) / (cs.L2Hits + cs.L2Misses)
				}
			}
			est := cur.estRows
			if est < 1 {
				est = 1
			}
			cur.spec.Adaptive.Record(cur.spec.TenantID, cur.spec.Table.RelOID, uint64(est), cur.actualRows, pagesDelta, l1Hits, l2Hits, execNs)
			if cur.spec.Optimizer != nil {
				cur.spec.Optimizer.RecordExecutionFeedback(uint64(est), cur.actualRows, 0, execNs)
			}
		}
		cur.resetResources()
	}
	return C.SQLITE_OK
}

func heapValToFloat64(v HeapVal) (float64, bool) {
	switch v.Kind {
	case ValInt64, ValBool, ValByte:
		return float64(v.I64), true
	case ValFloat64:
		return v.F64, true
	default:
		return 0, false
	}
}

func heapValToInt64(v HeapVal) (int64, bool) {
	switch v.Kind {
	case ValInt64, ValBool, ValByte:
		return v.I64, true
	default:
		return 0, false
	}
}

func evalFilterVal(f vtabFilter, val HeapVal) bool {
	switch f.op {
	case int(C.SQLITE_INDEX_CONSTRAINT_ISNULL):
		return val.Kind == ValNull
	case int(C.SQLITE_INDEX_CONSTRAINT_ISNOTNULL):
		return val.Kind != ValNull
	}
	if val.Kind == ValNull || f.valType == int(C.SQLITE_NULL) {
		return false
	}

	if f.colType == ColNumeric && val.Kind == ValString {
		var rhs string
		switch f.valType {
		case int(C.SQLITE_TEXT):
			rhs = f.strVal
		case int(C.SQLITE_INTEGER):
			rhs = strconv.FormatInt(f.intVal, 10)
		case int(C.SQLITE_FLOAT):
			rhs = strconv.FormatFloat(f.floatVal, 'f', -1, 64)
		default:
			return true
		}
		cmp := ComparePGNumeric(val.Str, rhs)
		switch f.op {
		case int(C.SQLITE_INDEX_CONSTRAINT_EQ):
			return cmp == 0
		case int(C.SQLITE_INDEX_CONSTRAINT_NE):
			return cmp != 0
		case int(C.SQLITE_INDEX_CONSTRAINT_LT):
			return cmp < 0
		case int(C.SQLITE_INDEX_CONSTRAINT_LE):
			return cmp <= 0
		case int(C.SQLITE_INDEX_CONSTRAINT_GT):
			return cmp > 0
		case int(C.SQLITE_INDEX_CONSTRAINT_GE):
			return cmp >= 0
		default:
			return true
		}
	}

	if (f.colType == ColInet || f.colType == ColCIDR) && val.Kind == ValString {
		if f.valType != int(C.SQLITE_TEXT) {
			return true
		}
		cmp := ComparePGInet(val.Str, f.strVal)
		switch f.op {
		case int(C.SQLITE_INDEX_CONSTRAINT_EQ):
			return cmp == 0
		case int(C.SQLITE_INDEX_CONSTRAINT_NE):
			return cmp != 0
		case int(C.SQLITE_INDEX_CONSTRAINT_LT):
			return cmp < 0
		case int(C.SQLITE_INDEX_CONSTRAINT_LE):
			return cmp <= 0
		case int(C.SQLITE_INDEX_CONSTRAINT_GT):
			return cmp > 0
		case int(C.SQLITE_INDEX_CONSTRAINT_GE):
			return cmp >= 0
		default:
			return true
		}
	}

	var cmp int
	switch f.valType {
	case int(C.SQLITE_INTEGER):
		if iv, ok := heapValToInt64(val); ok {
			if iv < f.intVal {
				cmp = -1
			} else if iv > f.intVal {
				cmp = 1
			}
		} else if fv, ok := heapValToFloat64(val); ok {
			target := float64(f.intVal)
			if fv < target {
				cmp = -1
			} else if fv > target {
				cmp = 1
			}
		} else {
			return true
		}
	case int(C.SQLITE_FLOAT):
		if fv, ok := heapValToFloat64(val); ok {
			if fv < f.floatVal {
				cmp = -1
			} else if fv > f.floatVal {
				cmp = 1
			}
		} else {
			return true
		}
	case int(C.SQLITE_TEXT):
		if val.Kind == ValString {
			if val.Str < f.strVal {
				cmp = -1
			} else if val.Str > f.strVal {
				cmp = 1
			}
		} else if val.Kind == ValByte {
			b := byte(val.I64)
			if len(f.strVal) == 0 || b > f.strVal[0] {
				cmp = 1
			} else if b < f.strVal[0] {
				cmp = -1
			} else if len(f.strVal) > 1 {
				cmp = -1
			}
		} else {
			return true
		}
	default:
		return true
	}

	switch f.op {
	case int(C.SQLITE_INDEX_CONSTRAINT_EQ):
		return cmp == 0
	case int(C.SQLITE_INDEX_CONSTRAINT_NE):
		return cmp != 0
	case int(C.SQLITE_INDEX_CONSTRAINT_LT):
		return cmp < 0
	case int(C.SQLITE_INDEX_CONSTRAINT_LE):
		return cmp <= 0
	case int(C.SQLITE_INDEX_CONSTRAINT_GT):
		return cmp > 0
	case int(C.SQLITE_INDEX_CONSTRAINT_GE):
		return cmp >= 0
	default:
		return true
	}
}

func (cur *pgVTabCursor) matchesFilters(vals []HeapVal) bool {
	for _, f := range cur.filters {
		if f.allColIdx < 0 || f.allColIdx >= len(vals) {
			continue
		}
		if !evalFilterVal(f, vals[f.allColIdx]) {
			return false
		}
	}
	return true
}

func resolveEnumCols(enumCols []map[uint32]string, dst []HeapVal) error {
	if enumCols == nil {
		return nil
	}
	for i, m := range enumCols {
		if m != nil && i < len(dst) && dst[i].Kind == ValInt64 {
			label, ok := m[uint32(dst[i].I64)]
			if !ok {
				return fmt.Errorf("%w: unknown enum oid %d", ErrUnsupportedType, dst[i].I64)
			}
			dst[i] = HeapVal{Kind: ValString, Str: label}
		}
	}
	return nil
}

func (cur *pgVTabCursor) decodeHeapTupleColumns(_ context.Context, tup []byte, thdr HeapTupleHeader, dst []HeapVal) error {
	if err := DecodeHeapColumnsWithTOASTAndMissingInto(tup, thdr, cur.spec.AllCols, cur.neededCols, dst, false, cur.toastFn, cur.spec.MissingCols); err != nil {
		return err
	}
	return resolveEnumCols(cur.spec.EnumCols, dst)
}

func (cur *pgVTabCursor) loadNextBatch(ctx context.Context) error {
	cur.releaseBatchMemory()
	if cur.budget == nil {
		cur.budget = MemoryBudgetFromContext(ctx)
	}
	cur.rows = cur.rows[:0]
	cur.numRows = 0
	cur.pageRowIdx = 0
	if cur.indexScanDone {
		cur.eof = true
		return nil
	}
	ncols := len(cur.spec.AllCols)
	cur.rowStride = ncols
	if cap(cur.rowBuf) < ncols {
		cur.rowBuf = make([]HeapVal, ncols)
	} else {
		cur.rowBuf = cur.rowBuf[:ncols]
	}

	var decodedColsPerTuple uint64
	if cur.neededCols == nil {
		decodedColsPerTuple = uint64(ncols)
	} else {
		for _, need := range cur.neededCols {
			if need {
				decodedColsPerTuple++
			}
		}
	}

	var filterCols []bool
	if len(cur.filters) > 0 {
		if cap(cur.filterCols) < ncols {
			cur.filterCols = make([]bool, ncols)
		} else {
			cur.filterCols = cur.filterCols[:ncols]
			clear(cur.filterCols)
		}
		filterCols = cur.filterCols
		for _, f := range cur.filters {
			if f.allColIdx >= 0 && f.allColIdx < ncols {
				filterCols[f.allColIdx] = true
			}
		}
	}

	if cur.parallelIter != nil {
		rows, n, ok, err := cur.parallelIter.Next()
		if err != nil {
			return err
		}
		if !ok {
			cur.eof = true
			return nil
		}
		if cur.budget != nil && len(rows) > 0 {
			const heapValSize = int64(unsafe.Sizeof(HeapVal{}))
			batchBytes := int64(len(rows)) * heapValSize
			for j := range rows {
				batchBytes += int64(len(rows[j].Str)) + int64(len(rows[j].Raw))
			}
			if berr := cur.budget.Reserve(batchBytes); berr != nil {
				return berr
			}
			cur.batchMemBytes += batchBytes
		}
		cur.rows = rows
		cur.numRows = n
		cur.actualRows += uint64(n)
		return nil
	}

	const (
		seqPrefetchBlocks = uint32(16)
		targetBatchRows   = 256
	)
	var singlePageBuf [PGPageSize]byte
	for cur.nextBlock < cur.nblocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		blk := cur.nextBlock
		cur.nextBlock++

		var pageData []byte
		if cur.nblocks > 1 {
			if cur.pageBatchPtr == nil {
				cur.pageBatchPtr = seqPageBatchPool.Get().(*[]byte)
			}
			batchBuf := *cur.pageBatchPtr
			if blk < cur.prefetchStart || blk >= cur.prefetchStart+cur.prefetchCount {
				want := cur.nblocks - blk
				if want > seqPrefetchBlocks {
					want = seqPrefetchBlocks
				}
				needBytes := int(want) * PGPageSize
				got, err := cur.spec.Adapter.ReadPagesInto(ctx, cur.rel, cur.snap, blk, want, batchBuf[:needBytes])
				if err != nil {
					return err
				}
				if got == 0 {
					cur.eof = true
					return nil
				}
				cur.prefetchStart = blk
				cur.prefetchCount = got
			}
			off := int(blk-cur.prefetchStart) * PGPageSize
			pageData = batchBuf[off : off+PGPageSize]
		} else {
			if err := cur.spec.Adapter.ReadPageInto(ctx, cur.rel, cur.snap, blk, singlePageBuf[:]); err != nil {
				return err
			}
			pageData = singlePageBuf[:]
		}
		vtabPagesRead.Add(1)
		if IsZeroPage(pageData) {
			continue
		}
		phdr, err := ParsePageHeader(pageData)
		if err != nil {
			return err
		}
		cur.lpBuf = ParseLinePointersInto(pageData, phdr, cur.lpBuf)
		for _, lp := range cur.lpBuf {
			if lp.Flags != LPNormal {
				continue
			}
			if err := ValidateLinePointer(lp, phdr); err != nil {
				return err
			}
			start := int(lp.Offset)
			end := start + int(lp.Length)
			tup := pageData[start:end]
			thdr, err := ParseHeapTupleHeader(tup)
			if err != nil {
				return err
			}
			vis, err := IsVisibleWithCLOG(ctx, thdr, cur.snap, cur.spec.CLOG)
			if err != nil {
				return err
			}
			if !vis {
				continue
			}
			vtabTuplesDecoded.Add(1)
			vtabColsDecoded.Add(decodedColsPerTuple)
			if len(filterCols) > 0 {
				if err := DecodeHeapColumnsWithTOASTAndMissingInto(tup, thdr, cur.spec.AllCols, filterCols, cur.rowBuf, false, cur.toastFn, cur.spec.MissingCols); err != nil {
					return err
				}
				if err := resolveEnumCols(cur.spec.EnumCols, cur.rowBuf); err != nil {
					return err
				}
				if !cur.matchesFilters(cur.rowBuf) {
					continue
				}
			}
			if err := cur.decodeHeapTupleColumns(ctx, tup, thdr, cur.rowBuf); err != nil {
				return err
			}
			if len(filterCols) == 0 && !cur.matchesFilters(cur.rowBuf) {
				continue
			}
			for j := range cur.rowBuf {
				cur.rowBuf[j].Materialize()
			}
			if cur.budget != nil {
				const heapValSize = int64(unsafe.Sizeof(HeapVal{}))
				rowBytes := int64(len(cur.rowBuf)) * heapValSize
				for j := range cur.rowBuf {
					rowBytes += int64(len(cur.rowBuf[j].Str)) + int64(len(cur.rowBuf[j].Raw))
				}
				if berr := cur.budget.Reserve(rowBytes); berr != nil {
					return berr
				}
				cur.batchMemBytes += rowBytes
			}
			vtabRowsMatched.Add(1)
			cur.actualRows++
			cur.rows = append(cur.rows, cur.rowBuf...)
			cur.numRows++
		}
		// Flush once we have accumulated a solid batch, or if we reached the end of the current prefetch window
		// (so LIMIT queries don't trigger unnecessary extra page fetches).
		if cur.numRows >= targetBatchRows || (cur.numRows > 0 && cur.nextBlock >= cur.prefetchStart+cur.prefetchCount) {
			return nil
		}
	}
	if cur.numRows > 0 {
		return nil
	}
	cur.eof = true
	return nil
}

func (cur *pgVTabCursor) parseFilterPlan(idxStr string, argc int, argv **C.sqlite3_value) {
	needed := make([]bool, len(cur.spec.AllCols))
	hasColMask := false

	if idxStr != "" {
		parts := strings.SplitN(idxStr, "|", 3)
		if len(parts) >= 1 && parts[0] != "" {
			if colUsed, err := strconv.ParseUint(parts[0], 16, 64); err == nil {
				hasColMask = true
				if (colUsed >> 63) != 0 {
					for _, allIdx := range cur.spec.VisibleIdx {
						needed[allIdx] = true
					}
				} else {
					for visIdx, allIdx := range cur.spec.VisibleIdx {
						if visIdx < 63 && (colUsed&(1<<uint(visIdx))) != 0 {
							needed[allIdx] = true
						}
					}
				}
			}
		}

		if len(parts) >= 2 && parts[1] != "" {
			var argVals []*C.sqlite3_value
			if argc > 0 && argv != nil {
				argVals = unsafe.Slice(argv, argc)
			}
			argIdx := 0
			for _, item := range strings.Split(parts[1], ",") {
				if item == "" {
					continue
				}
				kv := strings.SplitN(item, ":", 2)
				if len(kv) != 2 {
					continue
				}
				visCol, err1 := strconv.Atoi(kv[0])
				op, err2 := strconv.Atoi(kv[1])
				if err1 != nil || err2 != nil || visCol < 0 || visCol >= len(cur.spec.VisibleIdx) {
					continue
				}
				allCol := cur.spec.VisibleIdx[visCol]
				needed[allCol] = true

				f := vtabFilter{
					allColIdx: allCol,
					colType:   cur.spec.AllCols[allCol],
					op:        op,
				}
				if op != int(C.SQLITE_INDEX_CONSTRAINT_ISNULL) && op != int(C.SQLITE_INDEX_CONSTRAINT_ISNOTNULL) {
					if argIdx >= len(argVals) {
						continue
					}
					v := argVals[argIdx]
					argIdx++
					f.valType = int(C.sqlite3_value_type(v))
					switch f.valType {
					case int(C.SQLITE_INTEGER):
						f.intVal = int64(C.sqlite3_value_int64(v))
					case int(C.SQLITE_FLOAT):
						f.floatVal = float64(C.sqlite3_value_double(v))
					case int(C.SQLITE_TEXT):
						n := C.sqlite3_value_bytes(v)
						p := C.sqlite3_value_text(v)
						if n > 0 && p != nil {
							f.strVal = C.GoStringN((*C.char)(unsafe.Pointer(p)), n)
						}
					}
				}
				cur.filters = append(cur.filters, f)
			}
		}
	}

	if hasColMask {
		cur.neededCols = needed
	} else {
		cur.neededCols = nil
	}
}

func fillCursorCBatch(c *C.air_pg_cursor, cur *pgVTabCursor) C.int {
	if c == nil {
		return C.SQLITE_ERROR
	}
	if cur.eof || cur.numRows <= 0 {
		c.eof = 1
		c.batch_idx = 0
		c.batch_len = 0
		return C.SQLITE_OK
	}
	visIdx := cur.spec.VisibleIdx
	numCols := len(visIdx)
	numRows := cur.numRows
	stride := cur.rowStride
	needed := cur.neededCols

	// Pass 1: compute total C arena size for string/blob cells in this batch.
	var arenaBytes int
	for r := 0; r < numRows; r++ {
		rowBase := r * stride
		for _, allIdx := range visIdx {
			if needed != nil && !needed[allIdx] {
				continue
			}
			val := &cur.rows[rowBase+allIdx]
			switch val.Kind {
			case ValByte:
				arenaBytes++
			case ValString:
				arenaBytes += len(val.Str)
			case ValBytes:
				arenaBytes += len(val.Raw)
			}
		}
	}

	if rc := C.air_pg_cursor_prepare(c, C.int(numRows), C.int(numCols), C.size_t(arenaBytes)); rc != C.SQLITE_OK {
		return rc
	}

	cells := unsafe.Slice(c.cells, numRows*numCols)
	var arena []byte
	if arenaBytes > 0 {
		arena = unsafe.Slice((*byte)(unsafe.Pointer(c.arena)), arenaBytes)
	}

	// Pass 2: populate flat C cell array + contiguous arena (zero CGo calls).
	arenaOff := 0
	for r := 0; r < numRows; r++ {
		rowBase := r * stride
		cellBase := r * numCols
		for colI, allIdx := range visIdx {
			cell := &cells[cellBase+colI]
			if needed != nil && !needed[allIdx] {
				cell.kind = C.AIR_CELL_NULL
				continue
			}
			val := &cur.rows[rowBase+allIdx]
			switch val.Kind {
			case ValNull:
				cell.kind = C.AIR_CELL_NULL
			case ValBool, ValInt64:
				cell.kind = C.AIR_CELL_INT64
				cell.i64 = C.sqlite3_int64(val.I64)
			case ValFloat64:
				cell.kind = C.AIR_CELL_FLOAT64
				cell.f64 = C.double(val.F64)
			case ValByte:
				cell.kind = C.AIR_CELL_TEXT
				cell.len = 1
				cell.i64 = C.sqlite3_int64(arenaOff)
				arena[arenaOff] = byte(val.I64)
				arenaOff++
			case ValString:
				cell.kind = C.AIR_CELL_TEXT
				n := len(val.Str)
				cell.len = C.int(n)
				if n > 0 {
					cell.i64 = C.sqlite3_int64(arenaOff)
					copy(arena[arenaOff:arenaOff+n], val.Str)
					arenaOff += n
				} else {
					cell.i64 = 0
				}
			case ValBytes:
				cell.kind = C.AIR_CELL_BLOB
				n := len(val.Raw)
				cell.len = C.int(n)
				if n > 0 {
					cell.i64 = C.sqlite3_int64(arenaOff)
					copy(arena[arenaOff:arenaOff+n], val.Raw)
					arenaOff += n
				} else {
					cell.i64 = 0
				}
			default:
				cell.kind = C.AIR_CELL_NULL
			}
		}
	}

	c.rowid = C.sqlite3_int64(cur.rowid)
	return C.SQLITE_OK
}

//export goAirPGFilter
func goAirPGFilter(cursorID C.ulonglong, c *C.air_pg_cursor, idxNum C.int, idxStr *C.char, argc C.int, argv **C.sqlite3_value) C.int {
	cursorMu.RLock()
	cur, ok := cursorMap[uint64(cursorID)]
	cursorMu.RUnlock()
	if !ok || cur == nil {
		return C.SQLITE_ERROR
	}

	cur.resetResources()
	cur.eof = false
	cur.rowid = 0
	cur.nextBlock = 0
	cur.actualRows = 0
	cur.startTime = time.Now()
	cur.startPages = vtabPagesRead.Load()
	if idxStr != nil {
		cur.parseFilterPlan(C.GoString(idxStr), int(argc), argv)
	}

	ctx := context.Background()
	var sharedSnap *ReadSnapshot
	if qctx := getActiveQueryContext(cur.spec.db); qctx != nil {
		if qctx.ctx != nil {
			ctx = qctx.ctx
		}
		if qctx.snap != nil {
			if qctx.snap.TenantID != cur.spec.TenantID || qctx.snap.Generation != cur.spec.Generation || qctx.snap.released.Load() {
				cur.eof = true
				return C.SQLITE_ERROR
			}
			sharedSnap = qctx.snap
		}
	}
	if err := ctx.Err(); err != nil {
		cur.eof = true
		return C.SQLITE_INTERRUPT
	}
	cur.ctx = ctx

	if sharedSnap != nil {
		cur.snap = sharedSnap
		cur.ownsSnap = false
	} else {
		snap, err := cur.spec.Adapter.GetSnapshot(ctx, cur.spec.TenantID, cur.spec.Generation)
		if err != nil {
			cur.eof = true
			return C.SQLITE_ERROR
		}
		cur.snap = snap
		cur.ownsSnap = true
	}

	rel, err := cur.spec.Adapter.OpenRelation(ctx, RelationSpec{
		TenantID:   cur.spec.TenantID,
		Generation: cur.spec.Generation,
		SpcOID:     cur.spec.Table.SpcOID,
		DbOID:      cur.spec.Table.DbOID,
		RelNumber:  cur.spec.Table.RelNumber,
		ForkNum:    0,
	})
	if err != nil {
		if qctx := getActiveQueryContext(cur.spec.db); qctx != nil && qctx.lastErr == nil {
			qctx.lastErr = err
		}
		cur.resetResources()
		cur.eof = true
		return C.SQLITE_ERROR
	}
	cur.rel = rel

	meta, err := cur.spec.Adapter.GetRelationMetadata(ctx, rel, cur.snap)
	if err != nil {
		if qctx := getActiveQueryContext(cur.spec.db); qctx != nil && qctx.lastErr == nil {
			qctx.lastErr = err
		}
		cur.resetResources()
		cur.eof = true
		return C.SQLITE_ERROR
	}
	if !meta.Exists || meta.NBlocks == 0 {
		cur.eof = true
		return fillCursorCBatch(c, cur)
	}
	cur.nblocks = meta.NBlocks

	// Use the cost-based optimizer's selected index (idxNum > 0 => planIdx = idxNum - 1).
	// idxNum == 0 indicates the optimizer chose Sequential Scan (or no xBestIndex plan).
	chosenPlanIdx := int(idxNum) - 1
	if chosenPlanIdx >= 0 && chosenPlanIdx < len(cur.spec.IndexPlans) {
		tids, idxErr := scanBTreeIndexForTIDs(ctx, cur.spec.Adapter, cur.snap, cur.spec.IndexPlans[chosenPlanIdx], cur.filters)
		if idxErr == nil {
			cur.indexScanDone = true
			if err := cur.fetchVisibleTuplesByTIDs(ctx, tids); err != nil {
				if qctx := getActiveQueryContext(cur.spec.db); qctx != nil && qctx.lastErr == nil {
					qctx.lastErr = err
				}
				cur.resetResources()
				cur.eof = true
				return C.SQLITE_ERROR
			}
			cur.actualRows += uint64(cur.numRows)
			if !cur.eof {
				cur.rowid = 1
			}
			return fillCursorCBatch(c, cur)
		}
		// If the index relation was missing/corrupt/in-transition (e.g. REINDEX), fall back safely to sequential heap scan!
	}

	// Use parallel scan only when optimizer selected SeqScan with ParallelWorkers > 1
	// and table size >= 64 blocks.
	if cur.spec.Optimizer != nil && cur.nblocks >= 64 {
		qctx := getActiveQueryContext(cur.spec.db)
		if qctx != nil && qctx.lastPlan != nil {
			if okPar, workers := cur.spec.Optimizer.ShouldParallelize(qctx.lastPlan.Selected, 0); okPar {
				var fcols []bool
				if len(cur.filters) > 0 {
					fcols = make([]bool, len(cur.spec.AllCols))
					for _, f := range cur.filters {
						if f.allColIdx >= 0 && f.allColIdx < len(fcols) {
							fcols[f.allColIdx] = true
						}
					}
				}
				cur.rowStride = len(cur.spec.AllCols)
				cur.parallelIter = newParallelScanIter(
					ctx, cur.spec.Adapter, cur.spec.CLOG, cur.rel, cur.snap,
					cur.spec.AllCols, cur.spec.MissingCols, cur.neededCols, fcols, cur.filters, cur.toastFn,
					cur.nblocks, workers,
				)
			}
		}
	}

	if err := cur.loadNextBatch(ctx); err != nil {
		if qctx := getActiveQueryContext(cur.spec.db); qctx != nil && qctx.lastErr == nil {
			qctx.lastErr = err
		}
		cur.resetResources()
		cur.eof = true
		return C.SQLITE_ERROR
	}
	if !cur.eof {
		cur.rowid = 1
	}
	return fillCursorCBatch(c, cur)
}

//export goAirPGNextBatch
func goAirPGNextBatch(cursorID C.ulonglong, c *C.air_pg_cursor) C.int {
	cursorMu.RLock()
	cur, ok := cursorMap[uint64(cursorID)]
	cursorMu.RUnlock()
	if !ok || cur == nil {
		return C.SQLITE_ERROR
	}
	if cur.eof {
		c.eof = 1
		return C.SQLITE_OK
	}

	ctx := cur.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if err := cur.loadNextBatch(ctx); err != nil {
		cur.resetResources()
		cur.eof = true
		c.eof = 1
		return C.SQLITE_ERROR
	}
	if !cur.eof {
		cur.rowid = int64(c.rowid) + 1
	}
	return fillCursorCBatch(c, cur)
}
