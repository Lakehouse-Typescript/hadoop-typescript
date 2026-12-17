#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif
#include <node_api.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <errno.h>

typedef struct {
  void *address;
  size_t length;
  atomic_uint references;
  atomic_bool locked;
} locked_allocation;

static const napi_type_tag allocation_tag = { 0x1a28baf9c1d44372ULL, 0xb51f962cce7081a3ULL };

static void unlock_allocation(locked_allocation *allocation) {
  if (atomic_exchange(&allocation->locked, false)) munlock(allocation->address, allocation->length);
}

static void drop_reference(locked_allocation *allocation) {
  if (atomic_fetch_sub(&allocation->references, 1) == 1) {
    unlock_allocation(allocation);
    munmap(allocation->address, allocation->length);
    free(allocation);
  }
}

static void finalize_buffer(napi_env env, void *data, void *hint) {
  (void)env;
  (void)data;
  drop_reference(hint);
}

static void finalize_handle(napi_env env, void *data, void *hint) {
  (void)env;
  (void)hint;
  locked_allocation *allocation = data;
  unlock_allocation(allocation);
  drop_reference(allocation);
}

static napi_value allocate(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1], object, buffer;
  double requested;
  if (napi_get_cb_info(env, info, &argc, args, NULL, NULL) != napi_ok || argc != 1
      || napi_get_value_double(env, args[0], &requested) != napi_ok
      || !(requested > 0 && requested <= 9007199254740991.0)
      || requested > (double)SIZE_MAX) {
    napi_throw_range_error(env, NULL, "Invalid locked memory allocation length");
    return NULL;
  }
  size_t length = (size_t)requested;
  if ((double)length != requested) {
    napi_throw_range_error(env, NULL, "Locked memory allocation length must be an integer");
    return NULL;
  }
  void *address = mmap(NULL, length, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (address == MAP_FAILED) {
    napi_throw_error(env, NULL, strerror(errno));
    return NULL;
  }
  if (mlock(address, length) != 0) {
    int error = errno;
    munmap(address, length);
    napi_throw_error(env, NULL, strerror(error));
    return NULL;
  }
  locked_allocation *allocation = malloc(sizeof(*allocation));
  if (allocation == NULL) {
    munlock(address, length);
    munmap(address, length);
    napi_throw_error(env, NULL, "Could not allocate locked memory handle");
    return NULL;
  }
  allocation->address = address;
  allocation->length = length;
  atomic_init(&allocation->references, 1);
  atomic_init(&allocation->locked, true);
  if (napi_create_external_buffer(env, length, address, finalize_buffer, allocation, &buffer) != napi_ok) {
    drop_reference(allocation);
    napi_throw_error(env, NULL, "Could not create locked memory buffer");
    return NULL;
  }
  if (napi_create_object(env, &object) != napi_ok
      || napi_type_tag_object(env, object, &allocation_tag) != napi_ok) {
    unlock_allocation(allocation);
    napi_throw_error(env, NULL, "Could not create locked memory handle");
    return NULL;
  }
  atomic_fetch_add(&allocation->references, 1);
  if (napi_wrap(env, object, allocation, finalize_handle, NULL, NULL) != napi_ok) {
    drop_reference(allocation);
    unlock_allocation(allocation);
    napi_throw_error(env, NULL, "Could not wrap locked memory handle");
    return NULL;
  }
  if (napi_set_named_property(env, object, "buffer", buffer) != napi_ok) {
    napi_throw_error(env, NULL, "Could not expose locked memory buffer");
    return NULL;
  }
  return object;
}

static napi_value release(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1], result;
  bool valid = false;
  locked_allocation *allocation = NULL;
  if (napi_get_cb_info(env, info, &argc, args, NULL, NULL) != napi_ok || argc != 1
      || napi_check_object_type_tag(env, args[0], &allocation_tag, &valid) != napi_ok || !valid
      || napi_unwrap(env, args[0], (void **)&allocation) != napi_ok || allocation == NULL) {
    napi_throw_type_error(env, NULL, "Invalid locked memory handle");
    return NULL;
  }
  unlock_allocation(allocation);
  napi_get_undefined(env, &result);
  return result;
}

static napi_value page_size(napi_env env, napi_callback_info info) {
  (void)info;
  long size = sysconf(_SC_PAGESIZE);
  napi_value result;
  if (size <= 0 || napi_create_double(env, (double)size, &result) != napi_ok) {
    napi_throw_error(env, NULL, "Could not determine memory page size");
    return NULL;
  }
  return result;
}

static napi_value locked_memory_limit(napi_env env, napi_callback_info info) {
  (void)info;
  struct rlimit limit;
  napi_value result;
  if (getrlimit(RLIMIT_MEMLOCK, &limit) != 0) {
    napi_throw_error(env, NULL, "Could not determine the locked memory limit");
    return NULL;
  }
  if (limit.rlim_cur == RLIM_INFINITY) napi_get_null(env, &result);
  else napi_create_bigint_uint64(env, (uint64_t)limit.rlim_cur, &result);
  return result;
}

static napi_value initialize(napi_env env, napi_value exports) {
  napi_property_descriptor properties[] = {
    { "allocate", NULL, allocate, NULL, NULL, NULL, napi_default, NULL },
    { "release", NULL, release, NULL, NULL, NULL, napi_default, NULL },
    { "pageSize", NULL, page_size, NULL, NULL, NULL, napi_default, NULL },
    { "lockedMemoryLimit", NULL, locked_memory_limit, NULL, NULL, NULL, napi_default, NULL },
  };
  napi_define_properties(env, exports, sizeof(properties) / sizeof(properties[0]), properties);
  return exports;
}

NAPI_MODULE(NODE_GYP_MODULE_NAME, initialize)
