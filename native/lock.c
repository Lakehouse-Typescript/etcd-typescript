#define _GNU_SOURCE
#include <node_api.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#include <io.h>
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

static napi_value lock_file(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1], result;
  int32_t fd;
  napi_get_cb_info(env, info, &argc, args, NULL, NULL);
  if (argc != 1 || napi_get_value_int32(env, args[0], &fd) != napi_ok || fd < 0) {
    napi_throw_type_error(env, NULL, "A file descriptor is required");
    return NULL;
  }
#ifdef _WIN32
  OVERLAPPED overlap = {0};
  HANDLE handle = (HANDLE)_get_osfhandle(fd);
  if (handle == INVALID_HANDLE_VALUE || !LockFileEx(handle,
      LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlap)) {
    napi_throw_error(env, "ELOCKED", "The WAL is locked");
    return NULL;
  }
#else
  int status;
#if defined(__linux__) && defined(F_OFD_SETLK)
  struct flock lock = {0};
  lock.l_type = F_WRLCK;
  lock.l_whence = SEEK_SET;
  status = fcntl(fd, F_OFD_SETLK, &lock);
  if (status < 0 && errno == EINVAL) status = flock(fd, LOCK_EX | LOCK_NB);
#else
  status = flock(fd, LOCK_EX | LOCK_NB);
#endif
  if (status < 0) {
    napi_throw_error(env, "ELOCKED", strerror(errno));
    return NULL;
  }
#endif
  napi_get_undefined(env, &result);
  return result;
}

// bbolt locks its file this way, so etcd and etcdutl cannot open the database of a running member.
static napi_value lock_database(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1], result;
  int32_t fd;
  napi_get_cb_info(env, info, &argc, args, NULL, NULL);
  if (argc != 1 || napi_get_value_int32(env, args[0], &fd) != napi_ok || fd < 0) {
    napi_throw_type_error(env, NULL, "A file descriptor is required");
    return NULL;
  }
#ifdef _WIN32
  OVERLAPPED overlap = {0};
  overlap.Offset = 0xffffffff;
  overlap.OffsetHigh = 0xffffffff;
  HANDLE handle = (HANDLE)_get_osfhandle(fd);
  if (handle == INVALID_HANDLE_VALUE || !LockFileEx(handle,
      LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlap)) {
    napi_throw_error(env, "ELOCKED", "The database is locked");
    return NULL;
  }
#else
  if (flock(fd, LOCK_EX | LOCK_NB) < 0) {
    napi_throw_error(env, "ELOCKED", strerror(errno));
    return NULL;
  }
#endif
  napi_get_undefined(env, &result);
  return result;
}

static napi_value descriptor_limit(napi_env env, napi_callback_info info) {
  napi_value result;
  double limit;
#ifdef _WIN32
  limit = (double)_getmaxstdio();
#else
  struct rlimit resources;
  if (getrlimit(RLIMIT_NOFILE, &resources) != 0) {
    napi_throw_error(env, NULL, strerror(errno));
    return NULL;
  }
  limit = (double)resources.rlim_cur;
#endif
  napi_create_double(env, limit, &result);
  return result;
}

typedef struct {
  void *address;
  size_t size;
} pinned_file;

static void unpin_file(pinned_file *file) {
#ifndef _WIN32
  if (file->address) {
    munlock(file->address, file->size);
    munmap(file->address, file->size);
    file->address = NULL;
  }
#else
  (void)file;
#endif
}

static void finalize_pin(napi_env env, void *data, void *hint) {
  (void)env; (void)hint;
  pinned_file *file = data;
  unpin_file(file);
  free(file);
}

static napi_value pin_file(napi_env env, napi_callback_info info) {
#ifdef _WIN32
  (void)info;
  napi_throw_error(env, "ELOCKMEM", "File memory locking is unavailable on this platform");
  return NULL;
#else
  size_t argc = 1;
  napi_value args[1], result;
  int32_t fd;
  struct stat statbuf;
  napi_get_cb_info(env, info, &argc, args, NULL, NULL);
  if (argc != 1 || napi_get_value_int32(env, args[0], &fd) != napi_ok || fd < 0 ||
      fstat(fd, &statbuf) != 0 || statbuf.st_size <= 0) {
    napi_throw_type_error(env, NULL, "A nonempty file descriptor is required");
    return NULL;
  }
  size_t size = (size_t)statbuf.st_size;
  void *address = mmap(NULL, size, PROT_READ, MAP_SHARED, fd, 0);
  if (address == MAP_FAILED) { napi_throw_error(env, NULL, strerror(errno)); return NULL; }
  if (mlock(address, size) != 0) {
    int error = errno;
    munmap(address, size);
    napi_throw_error(env, "ELOCKMEM", strerror(error));
    return NULL;
  }
  pinned_file *file = malloc(sizeof(*file));
  if (!file) {
    munlock(address, size); munmap(address, size);
    napi_throw_error(env, NULL, "Memory allocation failed");
    return NULL;
  }
  file->address = address; file->size = size;
  if (napi_create_external(env, file, finalize_pin, NULL, &result) != napi_ok) {
    finalize_pin(env, file, NULL);
    napi_throw_error(env, NULL, "Cannot retain locked file");
    return NULL;
  }
  return result;
#endif
}

static napi_value release_file(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1], result;
  pinned_file *file;
  napi_get_cb_info(env, info, &argc, args, NULL, NULL);
  if (argc != 1 || napi_get_value_external(env, args[0], (void **)&file) != napi_ok) {
    napi_throw_type_error(env, NULL, "A locked file is required");
    return NULL;
  }
  unpin_file(file);
  napi_get_undefined(env, &result);
  return result;
}

static napi_value init(napi_env env, napi_value exports) {
  napi_value fn;
  napi_create_function(env, "lock", NAPI_AUTO_LENGTH, lock_file, NULL, &fn);
  napi_set_named_property(env, exports, "lock", fn);
  napi_create_function(env, "lockDatabase", NAPI_AUTO_LENGTH, lock_database, NULL, &fn);
  napi_set_named_property(env, exports, "lockDatabase", fn);
  napi_create_function(env, "fdLimit", NAPI_AUTO_LENGTH, descriptor_limit, NULL, &fn);
  napi_set_named_property(env, exports, "fdLimit", fn);
  napi_create_function(env, "pinFile", NAPI_AUTO_LENGTH, pin_file, NULL, &fn);
  napi_set_named_property(env, exports, "pinFile", fn);
  napi_create_function(env, "releaseFile", NAPI_AUTO_LENGTH, release_file, NULL, &fn);
  napi_set_named_property(env, exports, "releaseFile", fn);
  return exports;
}

NAPI_MODULE(NODE_GYP_MODULE_NAME, init)
