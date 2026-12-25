// Fork. Node has no call for glibc's malloc_trim, which gives the pages of freed memory back to the system.
// The module is one function: trim() resolves to the milliseconds the call took. The call runs on a libuv pool
// thread. It locks one malloc arena after another, so the main thread waits only when it needs the arena being
// trimmed, and never longer than the call takes.
#include <malloc.h>
#include <node_api.h>
#include <stdlib.h>
#include <time.h>

typedef struct {
  napi_async_work work;
  napi_deferred deferred;
  double ms;
} trim_job;

static void run(napi_env env, void *data) {
  (void)env;
  struct timespec from, to;
  clock_gettime(CLOCK_MONOTONIC, &from);
  malloc_trim(0);
  clock_gettime(CLOCK_MONOTONIC, &to);
  ((trim_job *)data)->ms = (to.tv_sec - from.tv_sec) * 1e3 + (to.tv_nsec - from.tv_nsec) / 1e6;
}

static void done(napi_env env, napi_status status, void *data) {
  trim_job *job = data;
  napi_value ms;
  // The environment is closing if this fails; nobody waits for the promise then.
  if (status == napi_ok && napi_create_double(env, job->ms, &ms) == napi_ok) napi_resolve_deferred(env, job->deferred, ms);
  napi_delete_async_work(env, job->work);
  free(job);
}

static napi_value trim(napi_env env, napi_callback_info info) {
  (void)info;
  napi_value promise, name;
  trim_job *job = calloc(1, sizeof *job);
  if (job == NULL
      || napi_create_string_utf8(env, "malloc_trim", NAPI_AUTO_LENGTH, &name) != napi_ok
      || napi_create_async_work(env, NULL, name, run, done, job, &job->work) != napi_ok) {
    free(job);
    napi_throw_error(env, NULL, "malloc_trim could not be prepared");
    return NULL;
  }
  if (napi_create_promise(env, &job->deferred, &promise) != napi_ok || napi_queue_async_work(env, job->work) != napi_ok) {
    napi_delete_async_work(env, job->work);
    free(job);
    napi_throw_error(env, NULL, "malloc_trim could not be queued");
    return NULL;
  }
  return promise;
}

NAPI_MODULE_INIT() {
  napi_value function;
  if (napi_create_function(env, "trim", NAPI_AUTO_LENGTH, trim, NULL, &function) != napi_ok) return exports;
  return function;
}
