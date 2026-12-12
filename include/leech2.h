/**
 * @file leech2.h
 * @brief C API for the leech2 library.
 *
 * leech2 tracks changes to tables, using a content-addressable chain of blocks.
 * Each block records the delta from the previous snapshot of every configured
 * table. A patch consolidates a range of blocks into a small buffer. The buffer
 * can be converted into SQL for applying changes downstream.
 */

#ifndef __LEECH2_H__
#define __LEECH2_H__

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/** Return code: the operation completed successfully. */
#define LCH_SUCCESS 0
/** Return code: the operation failed. */
#define LCH_FAILURE -1

/** Cell-callback return code (see lch_read_cell_cb_t and lch_table_begin_cb_t).
 */
#define LCH_END_OF_TABLE 1
/** Cell-callback return code (see lch_read_cell_cb_t) */
#define LCH_SKIP_RECORD 2

/**
 * @brief Log severity levels.
 *
 * @note Release builds strip trace-level logging at compile time.
 */
typedef enum {
  LCH_LOG_ERROR = 1, /**< Errors that abort an operation. */
  LCH_LOG_WARN = 2,  /**< Unexpected conditions that do not abort. */
  LCH_LOG_INFO = 3,  /**< High-level progress messages. */
  LCH_LOG_DEBUG = 4, /**< Detailed diagnostic messages. */
  LCH_LOG_TRACE = 5, /**< Very verbose tracing; debug builds only. */
} lch_log_level_t;

/**
 * @brief Value kind tag for lch_cell_t.
 *
 * Identifies which union member of a cell holds the value.
 */
typedef enum {
  LCH_VALUE_NULL = 0,    /**< SQL NULL; no union member is valid. */
  LCH_VALUE_TEXT = 1,    /**< Text value; the @c text member is valid. */
  LCH_VALUE_NUMBER = 2,  /**< Numeric value; the @c number member is valid. */
  LCH_VALUE_BOOLEAN = 3, /**< Boolean value; the @c boolean member is valid. */
} lch_kind_t;

/**
 * @brief A single typed value passed across the FFI boundary.
 */
typedef struct {
  /**
   * Must match the declared kind of the field this cell represents:
   *   - TEXT field    -> LCH_VALUE_TEXT or LCH_VALUE_NULL
   *   - NUMBER field  -> LCH_VALUE_NUMBER or LCH_VALUE_NULL
   *   - BOOLEAN field -> LCH_VALUE_BOOLEAN or LCH_VALUE_NULL
   *
   * LCH_VALUE_NULL is rejected on primary-key fields.
   */
  lch_kind_t kind;
  union {
    /** Valid when kind == LCH_VALUE_TEXT. Must not be NULL. */
    const char *text;
    /** Valid when kind == LCH_VALUE_NUMBER. Must be finite. */
    double number;
    /** Valid when kind == LCH_VALUE_BOOLEAN. */
    bool boolean;
  };
} lch_cell_t;

/**
 * @brief A named value, used to pass injected fields to lch_patch_to_sql().
 */
typedef struct {
  /** Column name. Null-terminated, non-empty, no control characters. */
  const char *name;
  /** The value. LCH_VALUE_NULL is not accepted. */
  lch_cell_t value;
} lch_field_t;

/**
 * @brief Owned byte buffer returned by the library.
 */
typedef struct {
  /** Pointer to @p len bytes owned by the library. */
  uint8_t *data;
  /** Length of the buffer in bytes. */
  size_t len;
} lch_buffer_t;

/**
 * @brief Callback type for receiving log messages.
 *
 * Do not call any lch_* functions from inside the callback.
 *
 * @param level     Severity level of the message.
 * @param msg       Null-terminated log message string. Only valid for the
 *                  duration of the callback invocation.
 * @param usr_data  Opaque pointer passed to lch_log_init().
 */
typedef void (*lch_log_callback_t)(lch_log_level_t level, const char *msg,
                                   void *usr_data);

/**
 * @brief Initialize logging with a callback.
 *
 * Installs a custom logger that delivers all log messages through @p callback.
 * Must be called before lch_init(). May be called again to replace @p callback
 * and @p usr_data. The caller is responsible for the lifetime of @p usr_data.
 * Safe to call concurrently from multiple threads.
 *
 * @param callback  Function to receive log messages (must not be NULL).
 * @param usr_data  Opaque pointer forwarded to every callback invocation.
 * @return LCH_SUCCESS on success, LCH_FAILURE on error.
 */
extern int lch_log_init(lch_log_callback_t callback, void *usr_data);

/**
 * @brief Return the leech2 library version.
 *
 * @return Pointer to a null-terminated string (e.g. "1.2.3").
 */
extern const char *lch_version(void);

/**
 * @brief Opaque configuration handle.
 *
 * Created by lch_init() and freed by lch_deinit(). The lch_config_t may be
 * shared by multiple threads.
 */
typedef struct LchConfig lch_config_t;

/**
 * @brief Initialize the library and load configuration.
 *
 * Parses the configuration found in @p work_dir and returns an opaque handle
 * used by all subsequent API calls.
 *
 * @param work_dir  Path to the leech2 work directory (must not be NULL, and
 *                  must be valid UTF-8).
 * @return An opaque config handle on success, or NULL on failure.
 *         The caller must free the handle with lch_deinit().
 */
extern lch_config_t *lch_init(const char *work_dir);

/**
 * @brief Free a configuration handle.
 *
 * Releases all resources associated with the handle. Passing NULL is a safe
 * no-op. After this call the handle is no longer valid.
 *
 * @param cfg  Handle previously returned by lch_init(), or NULL.
 */
extern void lch_deinit(lch_config_t *cfg);

/**
 * @brief Per-table setup hook for callback-backed tables and event streams.
 *
 * Invoked once, before the first cell callback for @p table.
 *
 * @param table     Null-terminated table name. Borrowed; valid only for the
 *                  duration of the call.
 * @param usr_data  Opaque pointer from lch_callbacks_t::usr_data.
 * @return LCH_SUCCESS to proceed to pulling cells from this table.
 *         LCH_END_OF_TABLE to report the table as empty.
 *         LCH_FAILURE to abort block creation.
 */
typedef int (*lch_table_begin_cb_t)(const char *table, void *usr_data);

/**
 * @brief Per-table teardown hook for callback-backed tables and event streams.
 *
 * Invoked once for every table lch_table_begin_cb_t that returned LCH_SUCCESS.
 *
 * @param table     Null-terminated table name. Borrowed; valid only for the
 *                  duration of the call.
 * @param usr_data  Opaque pointer from lch_callbacks_t::usr_data.
 * @return LCH_SUCCESS to indicate teardown completed.
 *         LCH_FAILURE to abort block creation.
 */
typedef int (*lch_table_end_cb_t)(const char *table, void *usr_data);

/**
 * @brief Cell callback for callback-backed tables and event streams.
 *
 * For a table, the rows are the table's current contents. For an event
 * stream, each row is one event, and the rows must only be events that no
 * earlier successful lch_block_create() or lch_events_spool() call has
 * received.
 *
 * Iteration contract:
 *   - Rows are requested in ascending order, starting from row == 0.
 *   - The order in which leech2 asks for columns within a row is unspecified.
 *   - A table is fully drained before any other table is processed.
 *
 * LCH_END_OF_TABLE / LCH_SKIP_RECORD on any cell short-circuits the rest
 * of the row: leech2 won't ask for the remaining cells, and any cells
 * already accepted for the row are discarded.
 *
 * @param table       Null-terminated table name. Borrowed.
 * @param row         0-based row index
 * @param col         0-based index of the field in the order the table's
 *                    fields are declared in the configuration.
 * @param field_name  Null-terminated name of the field at @p col. Borrowed.
 * @param out_cell    Zero-initialized on entry. Populate with type and value.
 * @param usr_data    Opaque pointer from lch_callbacks_t::usr_data.
 * @return One of:
 *         - LCH_SUCCESS         out_cell populated; leech2 will ask for the
 *                               remaining fields of this row and then
 *                               advance to row + 1.
 *         - LCH_END_OF_TABLE    No row exists at this index; iteration for
 *                               this table stops. May be returned from any
 *                               column.
 *         - LCH_SKIP_RECORD     Drop the current row; leech2 does not ask for
 *                               any remaining fields of this row and advances
 *                               to row + 1. May be returned from any column.
 *         - LCH_FAILURE         Unrecoverable error; lch_block_create() or
 *                               lch_events_spool() aborts.
 */
typedef int (*lch_read_cell_cb_t)(const char *table, size_t row, size_t col,
                                  const char *field_name, lch_cell_t *out_cell,
                                  void *usr_data);

/**
 * @brief Per-cell cleanup hook for callback-backed tables and event streams.
 *
 * Invoked once for each lch_read_cell_cb_t call that returned LCH_SUCCESS.
 *
 * @param cell      The lch_cell_t the read_cell implementation populated.
 * @param usr_data  Opaque pointer from lch_callbacks_t::usr_data.
 */
typedef void (*lch_destroy_cell_cb_t)(lch_cell_t *cell, void *usr_data);

/**
 * @brief Callback bundle for callback-backed tables and event streams.
 *
 * Initialize with designated initializers (e.g. `.read_cell = my_read_cell`)
 * rather than positional ones, so optional fields added in future releases
 * default to NULL without breaking the initializer.
 */
typedef struct {
  /** May be NULL if no per-table setup is needed. */
  lch_table_begin_cb_t table_begin;
  /** Required when any table in the config is callback-backed, or the config
   *  declares event streams. */
  lch_read_cell_cb_t read_cell;
  /** May be NULL if no per-cell cleanup is needed. */
  lch_destroy_cell_cb_t destroy_cell;
  /** May be NULL if no per-table teardown is needed. */
  lch_table_end_cb_t table_end;
  /** Opaque pointer forwarded verbatim to every invoked callback. May be
   *  NULL if the callbacks do not need shared state. */
  void *usr_data;
} lch_callbacks_t;

/**
 * @brief Create a new block from the current snapshot of every configured
 * table or event stream.
 *
 * @param cfg        Valid config handle (must not be NULL).
 * @param callbacks  Optional callback bundle. May be NULL when every table
 *                   in @p cfg is CSV-backed and no event streams are
 *                   declared.
 * @return LCH_SUCCESS on success, LCH_FAILURE on error.
 */
extern int lch_block_create(const lch_config_t *cfg,
                            const lch_callbacks_t *callbacks);

/**
 * @brief Spool the new events of an event stream for the next block.
 *
 * Pulls the new events of event stream @p stream through the callback bundle,
 * like lch_block_create() does, and spools them in the state directory. The
 * next lch_block_create() call puts them in its block.
 *
 * Treat the events as handed over only when this call returns LCH_SUCCESS; on
 * failure, nothing was spooled.
 *
 * @param cfg        Valid config handle (must not be NULL).
 * @param stream     Null-terminated name of the event stream (must not be
 *                   NULL).
 * @param callbacks  Callback bundle (must not be NULL).
 * @return LCH_SUCCESS on success, LCH_FAILURE on error.
 */
extern int lch_events_spool(const lch_config_t *cfg, const char *stream,
                            const lch_callbacks_t *callbacks);

/**
 * @brief Create a patch from HEAD back to a known hash.
 *
 * If @p hash is NULL the REPORTED hash is used as the starting point; if
 * REPORTED does not exist, genesis (the very beginning of the chain) is used.
 *
 * Passing an explicit @p hash allows callers to bypass the built-in REPORTED
 * mechanism (lch_patch_applied / lch_patch_failed) and implement their own
 * system for tracking which blocks have been reported.
 *
 * @param cfg       Valid config handle (must not be NULL).
 * @param hash      Last-known block hash (null-terminated string), or NULL.
 * @param[out] out  Receives the encoded patch buffer (must not be NULL).
 *                  Must eventually be freed with lch_buffer_free().
 * @return LCH_SUCCESS on success, LCH_FAILURE on error.
 */
extern int lch_patch_create(const lch_config_t *cfg, const char *hash,
                            lch_buffer_t *out);

/**
 * @brief Convert an encoded patch to SQL statements.
 *
 * If the patch contains no actionable changes, @p sql is set to NULL and the
 * function returns LCH_SUCCESS.
 *
 * Each field in @p injected adds a column to INSERT statements and a condition
 * to DELETE/UPDATE WHERE clauses. The kind tag determines how the value is
 * formatted as a SQL literal. Names must be unique and must not collide with a
 * column of any table or event stream.
 *
 * @param cfg           Valid config handle (must not be NULL).
 * @param patch         Encoded patch buffer (must not be NULL).
 * @param injected      Array of @p num_injected fields to inject. May be NULL
 *                      when @p num_injected is 0. Only read during the call.
 * @param num_injected  Number of fields in @p injected.
 * @param[out] sql      Receives a pointer to the SQL string, or NULL if the
 *                      patch is empty. Free with lch_string_free().
 * @return LCH_SUCCESS on success, LCH_FAILURE on error.
 */
extern int lch_patch_to_sql(const lch_config_t *cfg, const lch_buffer_t *patch,
                            const lch_field_t *injected, size_t num_injected,
                            char **sql);

/**
 * @brief Extract the head hash from an encoded patch.
 *
 * Decodes @p patch and returns its head hash -- the hash of the most recent
 * block consolidated into the patch -- as a newly allocated, null-terminated
 * string. The hash is always exactly 40 hexadecimal characters (SHA-1).
 *
 * @param patch     Encoded patch buffer (must not be NULL).
 * @param[out] out  Receives a pointer to the hash string (must not be NULL).
 *                  Must eventually be freed with lch_string_free().
 * @return LCH_SUCCESS on success, LCH_FAILURE on error.
 */
extern int lch_patch_hash(const lch_buffer_t *patch, char **out);

/**
 * @brief Mark a patch as applied.
 *
 * Updates the REPORTED file with the patch's head hash.
 *
 * @param cfg    Valid config handle (must not be NULL).
 * @param patch  Encoded patch buffer (must not be NULL).
 * @return LCH_SUCCESS on success, LCH_FAILURE on error.
 */
extern int lch_patch_applied(const lch_config_t *cfg,
                             const lch_buffer_t *patch);

/**
 * @brief Mark a patch as failed.
 *
 * Removes the REPORTED file so that the next lch_patch_create() produces a
 * full state patch. This is safe to call regardless of whether a REPORTED file
 * exists.
 *
 * @param cfg  Valid config handle (must not be NULL).
 * @return LCH_SUCCESS on success, LCH_FAILURE on error.
 */
extern int lch_patch_failed(const lch_config_t *cfg);

/**
 * @brief Free a library-owned buffer.
 *
 * Passing NULL is a safe no-op, as is passing a buffer with @c data set to
 * NULL. After this call, the buffer's @c data pointer is invalid and must not
 * be used.
 *
 * @param buf  Buffer to free, or NULL.
 */
extern void lch_buffer_free(lch_buffer_t *buf);

/**
 * @brief Free a null-terminated string returned by the library.
 *
 * Used for any C string produced by leech2. Passing NULL is a safe no-op.
 *
 * @param str  String to free, or NULL.
 */
extern void lch_string_free(char *str);

#ifdef __cplusplus
}
#endif

#endif /* __LEECH2_H__ */
