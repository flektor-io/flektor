#ifndef FLEKTOR_LOOPBACK_HOST_H
#define FLEKTOR_LOOPBACK_HOST_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Status codes: 0 ok, 1 invalid argument, 2 start failed, 3 stop failed, 4 panic contained,
 * 5 timeout. Every non-zero status may carry an owned UTF-8 error buffer. */
typedef struct FlektorLoopbackHost FlektorLoopbackHost;
typedef struct FlektorTestSession FlektorTestSession;

typedef struct FlektorLoopbackBuffer {
  uint8_t *data;
  size_t len;
} FlektorLoopbackBuffer;

/* ABI major version (2). */
uint32_t flektor_loopback_host_abi_version(void);
/* Owned UTF-8 JSON: bridge, ABI, contract, SDK/host versions, source revision, target triple,
 * compiled profile and capabilities, and maxOptionsBytes. Release with buffer_free. */
int32_t flektor_loopback_host_info(FlektorLoopbackBuffer *out_info,
                                   FlektorLoopbackBuffer *out_error);
/* ABI 2.4. Runs the managed process Host over inherited stdin and stdout. out_error may be NULL;
 * returned error storage belongs to the caller until buffer_free. Panics are contained. */
int32_t flektor_loopback_process_host_run(FlektorLoopbackBuffer *out_error);
int32_t flektor_loopback_host_start(const uint8_t *options_json,
                                    size_t options_len,
                                    FlektorLoopbackHost **out_host,
                                    FlektorLoopbackBuffer *out_error);
/* Signals a startupId from options JSON. The matching start call joins its worker before returning. */
int32_t flektor_loopback_host_cancel_start(const uint8_t *startup_id,
                                           size_t startup_id_len,
                                           FlektorLoopbackBuffer *out_error);
int32_t flektor_loopback_host_endpoint(const FlektorLoopbackHost *host,
                                       FlektorLoopbackBuffer *out_endpoint,
                                       FlektorLoopbackBuffer *out_error);
int32_t flektor_loopback_host_token(const FlektorLoopbackHost *host,
                                    FlektorLoopbackBuffer *out_token,
                                    FlektorLoopbackBuffer *out_error);
/* Available when hostConfig.admin.enabled is true; otherwise returns status 1. */
int32_t flektor_loopback_host_admin_endpoint(const FlektorLoopbackHost *host,
                                            FlektorLoopbackBuffer *out_endpoint,
                                            FlektorLoopbackBuffer *out_error);
/* Available when hostConfig.admin.enabled is true; otherwise returns status 1. */
int32_t flektor_loopback_host_admin_token(const FlektorLoopbackHost *host,
                                          FlektorLoopbackBuffer *out_token,
                                          FlektorLoopbackBuffer *out_error);
/* Dispatches a scoped workflow circuit-breaker operation. The request and response are UTF-8 JSON;
 * requests above 64 KiB are rejected. The caller owns both returned buffers until buffer_free. */
int32_t flektor_loopback_host_workflow_circuit_breaker(const FlektorLoopbackHost *host,
                                                       const uint8_t *request_json,
                                                       size_t request_len,
                                                       FlektorLoopbackBuffer *out_response,
                                                       FlektorLoopbackBuffer *out_error);
/* deadline_ms == 0 selects the Host's configured closeTimeoutMs (30000 ms by default); values
 * above 300000 are rejected. Returns 5 (timeout) when the host is still shutting down at the
 * deadline; shutdown then continues in the background and the handle is already stopped.
 * Repeated calls are idempotent. */
int32_t flektor_loopback_host_stop(FlektorLoopbackHost *host,
                                   uint64_t deadline_ms,
                                   FlektorLoopbackBuffer *out_error);
void flektor_loopback_host_free(FlektorLoopbackHost *host);
void flektor_loopback_host_buffer_free(FlektorLoopbackBuffer *buffer);

/* Available in test-session builds. Options and requests are UTF-8 JSON buffers. The caller owns
 * the returned opaque handle until test_session_free, and owns returned buffers until
 * host_buffer_free. Pointers must remain valid for the duration of each call; options and request
 * bytes are copied before return. Panics are contained at these entry points. */
int32_t flektor_loopback_test_session_create(const uint8_t *options_json,
                                            size_t options_len,
                                            FlektorTestSession **out_session,
                                            FlektorLoopbackBuffer *out_error);
int32_t flektor_loopback_test_session_dispatch(const FlektorTestSession *session,
                                              const uint8_t *request_json,
                                              size_t request_len,
                                              FlektorLoopbackBuffer *out_response,
                                              FlektorLoopbackBuffer *out_error);
void flektor_loopback_test_session_free(FlektorTestSession *session);

#ifdef __cplusplus
}
#endif

#endif
