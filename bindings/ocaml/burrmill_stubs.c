/* OCaml stubs over burrmill.h. The runtime lock is released while the engine works. */
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include <caml/alloc.h>
#include <caml/callback.h>
#include <caml/custom.h>
#include <caml/fail.h>
#include <caml/memory.h>
#include <caml/mlvalues.h>
#include <caml/threads.h>

#include "burrmill.h"

/* `users` counts the open handle and each call in flight, so `close` from another thread or
   domain never frees an engine under a query. */
struct handle {
  pthread_mutex_t lock;
  struct BurrmillEngine *engine;
  int users;
  int closed;
};

#define Handle_val(v) (*(struct handle **)Data_custom_val(v))

static void drop_user(struct handle *h) {
  pthread_mutex_lock(&h->lock);
  int last = --h->users == 0;
  pthread_mutex_unlock(&h->lock);
  if (last) {
    burrmill_close(h->engine);
    h->engine = NULL;
  }
}

static void close_handle(struct handle *h) {
  pthread_mutex_lock(&h->lock);
  int first = !h->closed;
  h->closed = 1;
  pthread_mutex_unlock(&h->lock);
  if (first) drop_user(h);
}

static void finalize(value v) {
  struct handle *h = Handle_val(v);
  close_handle(h);
  pthread_mutex_destroy(&h->lock);
  free(h);
}

static struct custom_operations ops = {
    "burrmill.engine",          finalize,
    custom_compare_default,     custom_hash_default,
    custom_serialize_default,   custom_deserialize_default,
    custom_compare_ext_default, custom_fixed_length_default};

static struct handle *use(value v) {
  struct handle *h = Handle_val(v);
  pthread_mutex_lock(&h->lock);
  int closed = h->closed;
  if (!closed) h->users++;
  pthread_mutex_unlock(&h->lock);
  if (closed) caml_invalid_argument("burrmill: the engine is closed");
  return h;
}

/* A copy the C side owns: an OCaml string may move once the lock is released. */
static char *copy(value s) {
  if (!caml_string_is_c_safe(s)) caml_invalid_argument("burrmill: a NUL in a string");
  return caml_stat_strdup(String_val(s));
}

static void fail(enum BurrmillStatus status, char *error) {
  CAMLparam0();
  CAMLlocalN(args, 2);
  args[0] = Val_int(status);
  args[1] = caml_copy_string(error ? error : "");
  burrmill_string_free(error);
  caml_raise_with_args(*caml_named_value("burrmill.error"), 2, args);
  CAMLnoreturn;
}

value bm_ml_open(value path, value table) {
  CAMLparam2(path, table);
  CAMLlocal1(result);
  struct handle *h = calloc(1, sizeof *h);
  if (!h) caml_raise_out_of_memory();
  pthread_mutex_init(&h->lock, NULL);
  h->users = 1;
  /* The custom block owns `h` from here, whatever raises. */
  result = caml_alloc_custom(&ops, sizeof h, 0, 1);
  Handle_val(result) = h;

  char *p = copy(path);
  char *t = Is_some(table) ? copy(Some_val(table)) : NULL;
  char *error = NULL;
  caml_release_runtime_system();
  enum BurrmillStatus status = burrmill_open(p, t, &h->engine, &error);
  caml_acquire_runtime_system();
  caml_stat_free(p);
  if (t) caml_stat_free(t);
  if (status != BURRMILL_STATUS_OK) fail(status, error);
  CAMLreturn(result);
}

static value cons(value head, value tail) {
  CAMLparam2(head, tail);
  CAMLlocal1(cell);
  cell = caml_alloc_small(2, Tag_cons);
  Field(cell, 0) = head;
  Field(cell, 1) = tail;
  CAMLreturn(cell);
}

/* Row `row` of a UTF-8 column: validity bits, int32 offsets, bytes. */
static value utf8(const struct ArrowArray *column, int64_t row) {
  CAMLparam0();
  CAMLlocal1(s);
  int64_t i = column->offset + row;
  const uint8_t *valid = column->buffers[0];
  if (valid && !(valid[i / 8] & (1 << (i % 8)))) CAMLreturn(Val_none);
  const int32_t *offsets = column->buffers[1];
  const char *bytes = column->buffers[2];
  int32_t length = offsets[i + 1] - offsets[i];
  s = caml_alloc_initialized_string(length, length ? bytes + offsets[i] : "");
  CAMLreturn(caml_alloc_some(s));
}

value bm_ml_sql(value engine, value statement) {
  CAMLparam2(engine, statement);
  CAMLlocal5(columns, rows, row, cell, result);
  char *sql = copy(statement);
  struct handle *h = use(engine);
  struct ArrowArrayStream stream;
  char *error = NULL;
  caml_release_runtime_system();
  enum BurrmillStatus status = burrmill_sql_text(h->engine, sql, &stream, &error);
  drop_user(h);
  caml_acquire_runtime_system();
  caml_stat_free(sql);
  if (status != BURRMILL_STATUS_OK) fail(status, error);

  columns = Val_emptylist;
  rows = Val_emptylist;
  struct ArrowSchema schema;
  if (stream.get_schema(&stream, &schema) != 0) goto broken;
  for (int64_t c = 0; c < schema.n_children; c++)
    columns = cons(caml_copy_string(schema.children[c]->name), columns);
  schema.release(&schema);

  for (;;) {
    struct ArrowArray batch;
    if (stream.get_next(&stream, &batch) != 0) goto broken;
    if (!batch.release) break;
    for (int64_t r = 0; r < batch.length; r++) {
      row = Val_emptylist;
      for (int64_t c = batch.n_children - 1; c >= 0; c--) {
        cell = utf8(batch.children[c], batch.offset + r);
        row = cons(cell, row);
      }
      rows = cons(row, rows);
    }
    batch.release(&batch);
  }
  stream.release(&stream);
  result = caml_alloc_tuple(2);
  Store_field(result, 0, columns);
  Store_field(result, 1, rows);
  CAMLreturn(result);

broken:
  stream.release(&stream);
  caml_failwith("burrmill: the Arrow stream failed");
}

value bm_ml_receipt(value engine, value statement) {
  CAMLparam2(engine, statement);
  CAMLlocal1(result);
  char *sql = copy(statement);
  struct handle *h = use(engine);
  char *receipt = NULL, *error = NULL;
  caml_release_runtime_system();
  enum BurrmillStatus status = burrmill_receipt(h->engine, sql, NULL, &receipt, &error);
  drop_user(h);
  caml_acquire_runtime_system();
  caml_stat_free(sql);
  if (status != BURRMILL_STATUS_OK) fail(status, error);
  result = caml_copy_string(receipt);
  burrmill_string_free(receipt);
  CAMLreturn(result);
}

value bm_ml_verify(value engine, value receipt) {
  CAMLparam2(engine, receipt);
  char *text = copy(receipt);
  struct handle *h = use(engine);
  char *error = NULL;
  caml_release_runtime_system();
  enum BurrmillStatus status = burrmill_verify(h->engine, text, &error);
  drop_user(h);
  caml_acquire_runtime_system();
  caml_stat_free(text);
  if (status != BURRMILL_STATUS_OK) fail(status, error);
  CAMLreturn(Val_unit);
}

value bm_ml_close(value engine) {
  CAMLparam1(engine);
  close_handle(Handle_val(engine));
  CAMLreturn(Val_unit);
}
