#include <node_api.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

#ifdef __APPLE__
#include <GSS/GSS.h>
#else
#include <gssapi/gssapi.h>
#include <gssapi/gssapi_ext.h>
#include <krb5.h>
#endif

typedef struct {
  gss_ctx_id_t context;
  gss_name_t target;
  gss_cred_id_t credential;
  char *principal;
  char *store;
  int acceptor;
  int initialized;
  int busy;
  int closed;
} gss_context;

typedef struct {
  napi_async_work work;
  napi_deferred deferred;
  napi_ref reference;
  gss_context *context;
  unsigned char *input;
  size_t input_length;
  int operation;
  int confidential;
  int complete;
  int encrypted;
  uint32_t size_limit;
  gss_buffer_desc output;
  char *identity;
  size_t identity_length;
  char error[1024];
} gss_job;

static unsigned char krb5_oid_bytes[] = { 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02 };
static gss_OID_desc krb5_oid = { sizeof(krb5_oid_bytes), krb5_oid_bytes };
static gss_OID_set_desc krb5_mechs = { 1, &krb5_oid };
#ifndef __APPLE__
static unsigned char krb5_name_oid_bytes[] = { 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02, 0x01 };
static gss_OID_desc krb5_name_oid = { sizeof(krb5_name_oid_bytes), krb5_name_oid_bytes };
#endif

static void release_context(gss_context *context) {
  OM_uint32 minor;
  if (context->context != GSS_C_NO_CONTEXT) {
    gss_delete_sec_context(&minor, &context->context, GSS_C_NO_BUFFER);
  }
  if (context->target != GSS_C_NO_NAME) gss_release_name(&minor, &context->target);
  if (context->credential != GSS_C_NO_CREDENTIAL) gss_release_cred(&minor, &context->credential);
}

static void finalize_context(napi_env env, void *data, void *hint) {
  (void)env;
  (void)hint;
  gss_context *context = data;
  release_context(context);
  free(context->principal);
  free(context->store);
  free(context);
}

static char *get_string(napi_env env, napi_value value) {
  size_t length = 0;
  if (napi_get_value_string_utf8(env, value, NULL, 0, &length) != napi_ok || length == 0 || length > 65535) return NULL;
  char *result = malloc(length + 1);
  if (result == NULL) return NULL;
  size_t written = 0;
  if (napi_get_value_string_utf8(env, value, result, length + 1, &written) != napi_ok
      || written != length || strlen(result) != length) {
    free(result);
    return NULL;
  }
  return result;
}

static void set_error(gss_job *job, const char *operation, OM_uint32 major, OM_uint32 minor) {
  gss_buffer_desc message = GSS_C_EMPTY_BUFFER;
  OM_uint32 ignored, context = 0;
  gss_display_status(&ignored, major, GSS_C_GSS_CODE, &krb5_oid, &context, &message);
  snprintf(job->error, sizeof(job->error), "%s failed (GSS %u, minor %u): %.*s",
    operation, major, minor, (int)(message.length > 700 ? 700 : message.length),
    message.value == NULL ? "" : (char *)message.value);
  if (message.value != NULL) gss_release_buffer(&ignored, &message);
}

static void set_identity(gss_job *job, gss_name_t source) {
  gss_buffer_desc display = GSS_C_EMPTY_BUFFER;
  OM_uint32 minor, major = gss_display_name(&minor, source, &display, NULL);
  if (major != GSS_S_COMPLETE) {
    set_error(job, "gss_display_name", major, minor);
    return;
  }
  job->identity = malloc(display.length + 1);
  if (job->identity == NULL) snprintf(job->error, sizeof(job->error), "Out of memory");
  else {
    memcpy(job->identity, display.value, display.length);
    job->identity[display.length] = '\0';
    job->identity_length = display.length;
  }
  gss_release_buffer(&minor, &display);
}

static int initialize_context(gss_job *job) {
  gss_context *context = job->context;
  OM_uint32 major, minor;
  gss_buffer_desc name = { strlen(context->principal), context->principal };
#ifdef __APPLE__
  gss_OID name_type = GSS_C_NT_USER_NAME;
#else
  gss_OID name_type = &krb5_name_oid;
#endif
  major = gss_import_name(&minor, &name, name_type, &context->target);
  if (major != GSS_S_COMPLETE) {
    set_error(job, "gss_import_name", major, minor);
    return 0;
  }
  if (context->acceptor || context->store != NULL) {
    gss_name_t desired = context->acceptor ? context->target : GSS_C_NO_NAME;
    gss_cred_usage_t usage = context->acceptor ? GSS_C_ACCEPT : GSS_C_INITIATE;
#if !defined(__APPLE__)
    if (context->store != NULL) {
      gss_key_value_element_desc element = { context->acceptor ? "keytab" : "ccache", context->store };
      gss_key_value_set_desc store = { 1, &element };
      major = gss_acquire_cred_from(&minor, desired, GSS_C_INDEFINITE, &krb5_mechs, usage,
        &store, &context->credential, NULL, NULL);
    } else
#else
    if (context->store != NULL) {
      snprintf(job->error, sizeof(job->error), "Explicit GSS credential stores are unavailable on this platform");
      return 0;
    } else
#endif
    {
      major = gss_acquire_cred(&minor, desired, GSS_C_INDEFINITE, &krb5_mechs, usage,
        &context->credential, NULL, NULL);
    }
    if (major != GSS_S_COMPLETE) {
      set_error(job, "gss_acquire_cred", major, minor);
      return 0;
    }
  }
  context->initialized = 1;
  return 1;
}

static void execute_job(napi_env env, void *data) {
  (void)env;
  gss_job *job = data;
  gss_context *context = job->context;
  OM_uint32 major = GSS_S_COMPLETE, minor = 0, flags = 0;
  gss_buffer_desc input = { job->input_length, job->input };
  if (job->operation == 0) {
    if (!context->initialized && !initialize_context(job)) return;
    if (context->acceptor) {
      gss_name_t source = GSS_C_NO_NAME;
      gss_OID mechanism = GSS_C_NO_OID;
      major = gss_accept_sec_context(&minor, &context->context, context->credential, &input,
        GSS_C_NO_CHANNEL_BINDINGS, &source, &mechanism, &job->output, &flags, NULL, NULL);
      if ((major == GSS_S_COMPLETE || major == GSS_S_CONTINUE_NEEDED) && mechanism != GSS_C_NO_OID
          && (mechanism->length != krb5_oid.length || memcmp(mechanism->elements, krb5_oid.elements, krb5_oid.length) != 0)) {
        snprintf(job->error, sizeof(job->error), "The negotiated GSS mechanism is not Kerberos");
      }
      if (major == GSS_S_COMPLETE && source != GSS_C_NO_NAME && job->error[0] == '\0') {
        set_identity(job, source);
      }
      if (source != GSS_C_NO_NAME) gss_release_name(&minor, &source);
    } else {
      gss_buffer_t token = job->input_length == 0 ? GSS_C_NO_BUFFER : &input;
      major = gss_init_sec_context(&minor, context->credential, &context->context, context->target,
        &krb5_oid, GSS_C_MUTUAL_FLAG | GSS_C_REPLAY_FLAG | GSS_C_SEQUENCE_FLAG | GSS_C_INTEG_FLAG | GSS_C_CONF_FLAG,
        0, GSS_C_NO_CHANNEL_BINDINGS, token, NULL, &job->output, &flags, NULL);
      if (major == GSS_S_COMPLETE) {
        gss_name_t source = GSS_C_NO_NAME;
        OM_uint32 inquiry_minor, inquiry_major = gss_inquire_context(&inquiry_minor, context->context,
          &source, NULL, NULL, NULL, NULL, NULL, NULL);
        if (inquiry_major != GSS_S_COMPLETE) set_error(job, "gss_inquire_context", inquiry_major, inquiry_minor);
        else if (source != GSS_C_NO_NAME) set_identity(job, source);
        if (source != GSS_C_NO_NAME) gss_release_name(&inquiry_minor, &source);
      }
    }
    if (major != GSS_S_COMPLETE && major != GSS_S_CONTINUE_NEEDED) {
      set_error(job, context->acceptor ? "gss_accept_sec_context" : "gss_init_sec_context", major, minor);
      return;
    }
    job->complete = major == GSS_S_COMPLETE;
    if (job->complete && ((!(flags & GSS_C_MUTUAL_FLAG) && !context->acceptor) || !(flags & GSS_C_INTEG_FLAG))) {
      snprintf(job->error, sizeof(job->error), "Kerberos context lacks mutual authentication or integrity");
    }
  } else if (job->operation == 1) {
    major = gss_wrap(&minor, context->context, job->confidential, GSS_C_QOP_DEFAULT, &input, &job->encrypted, &job->output);
    if (major != GSS_S_COMPLETE) set_error(job, "gss_wrap", major, minor);
    else if (job->confidential && !job->encrypted) snprintf(job->error, sizeof(job->error), "GSS confidentiality was not applied");
  } else if (job->operation == 2) {
    major = gss_unwrap(&minor, context->context, &input, &job->output, &job->encrypted, NULL);
    if (major != GSS_S_COMPLETE) set_error(job, "gss_unwrap", major, minor);
  } else {
    if (job->input_length != 4) {
      snprintf(job->error, sizeof(job->error), "Invalid GSS wrap size");
      return;
    }
    uint32_t maximum = ((uint32_t)job->input[0] << 24) | ((uint32_t)job->input[1] << 16)
      | ((uint32_t)job->input[2] << 8) | (uint32_t)job->input[3];
    major = gss_wrap_size_limit(&minor, context->context, job->confidential, GSS_C_QOP_DEFAULT,
      maximum, &job->size_limit);
    if (major != GSS_S_COMPLETE) set_error(job, "gss_wrap_size_limit", major, minor);
  }
}

static void complete_job(napi_env env, napi_status status, void *data) {
  gss_job *job = data;
  gss_context *context = job->context;
  OM_uint32 minor;
  context->busy = 0;
  if (status != napi_ok && job->error[0] == '\0') snprintf(job->error, sizeof(job->error), "GSS operation was cancelled");
  if (job->error[0] != '\0') {
    context->closed = 1;
    napi_value message, error;
    napi_create_string_utf8(env, job->error, NAPI_AUTO_LENGTH, &message);
    napi_create_error(env, NULL, message, &error);
    napi_reject_deferred(env, job->deferred, error);
  } else {
    napi_value result, output, value;
    napi_create_object(env, &result);
    napi_create_buffer_copy(env, job->output.length, job->output.value, NULL, &output);
    napi_set_named_property(env, result, "data", output);
    napi_get_boolean(env, job->complete, &value);
    napi_set_named_property(env, result, "complete", value);
    napi_get_boolean(env, job->encrypted, &value);
    napi_set_named_property(env, result, "encrypted", value);
    napi_create_uint32(env, job->size_limit, &value);
    napi_set_named_property(env, result, "sizeLimit", value);
    if (job->identity != NULL) {
      napi_create_string_utf8(env, job->identity, job->identity_length, &value);
      napi_set_named_property(env, result, "identity", value);
    }
    napi_resolve_deferred(env, job->deferred, result);
  }
  if (context->closed) release_context(context);
  if (job->output.value != NULL) gss_release_buffer(&minor, &job->output);
  free(job->input);
  free(job->identity);
  napi_delete_reference(env, job->reference);
  napi_delete_async_work(env, job->work);
  free(job);
}

static napi_value create_context(napi_env env, napi_callback_info info) {
  size_t argc = 3;
  napi_value args[3], result;
  napi_get_cb_info(env, info, &argc, args, NULL, NULL);
  bool acceptor = false;
  if (argc < 2 || napi_get_value_bool(env, args[0], &acceptor) != napi_ok) {
    napi_throw_type_error(env, NULL, "Expected an acceptor flag and a Kerberos principal");
    return NULL;
  }
  gss_context *context = calloc(1, sizeof(*context));
  if (context == NULL) { napi_throw_error(env, NULL, "Out of memory"); return NULL; }
  context->context = GSS_C_NO_CONTEXT;
  context->target = GSS_C_NO_NAME;
  context->credential = GSS_C_NO_CREDENTIAL;
  context->acceptor = acceptor;
  context->principal = get_string(env, args[1]);
  if (argc > 2) {
    napi_valuetype type;
    napi_typeof(env, args[2], &type);
    if (type != napi_undefined && type != napi_null) context->store = get_string(env, args[2]);
    if (type != napi_undefined && type != napi_null && context->store == NULL) {
      finalize_context(env, context, NULL);
      napi_throw_type_error(env, NULL, "Invalid GSS credential store");
      return NULL;
    }
  }
  if (context->principal == NULL) {
    finalize_context(env, context, NULL);
    napi_throw_type_error(env, NULL, "Invalid Kerberos principal");
    return NULL;
  }
  napi_create_external(env, context, finalize_context, NULL, &result);
  return result;
}

static napi_value run_context(napi_env env, napi_callback_info info) {
  size_t argc = 4;
  napi_value args[4], result, name;
  napi_get_cb_info(env, info, &argc, args, NULL, NULL);
  gss_context *context = NULL;
  int32_t operation = -1;
  void *input = NULL;
  size_t length = 0;
  bool confidential = false;
  if (argc != 4 || napi_get_value_external(env, args[0], (void **)&context) != napi_ok || context == NULL
      || napi_get_value_int32(env, args[1], &operation) != napi_ok || operation < 0 || operation > 3
      || napi_get_buffer_info(env, args[2], &input, &length) != napi_ok || length > 256 * 1024 * 1024
      || napi_get_value_bool(env, args[3], &confidential) != napi_ok) {
    napi_throw_type_error(env, NULL, "Invalid GSS operation");
    return NULL;
  }
  if (context->closed || context->busy || (operation != 0 && context->context == GSS_C_NO_CONTEXT)) {
    napi_throw_error(env, NULL, "GSS context is closed, busy, or uninitialized");
    return NULL;
  }
  gss_job *job = calloc(1, sizeof(*job));
  if (job == NULL) { napi_throw_error(env, NULL, "Out of memory"); return NULL; }
  if (length > 0) {
    job->input = malloc(length);
    if (job->input == NULL) { free(job); napi_throw_error(env, NULL, "Out of memory"); return NULL; }
    memcpy(job->input, input, length);
  }
  job->input_length = length;
  job->context = context;
  job->operation = operation;
  job->confidential = confidential;
  context->busy = 1;
  napi_create_promise(env, &job->deferred, &result);
  napi_create_reference(env, args[0], 1, &job->reference);
  napi_create_string_utf8(env, "Hadoop GSSAPI", NAPI_AUTO_LENGTH, &name);
  napi_create_async_work(env, NULL, name, execute_job, complete_job, job, &job->work);
  napi_queue_async_work(env, job->work);
  return result;
}

static napi_value close_context(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1], result;
  napi_get_cb_info(env, info, &argc, args, NULL, NULL);
  gss_context *context = NULL;
  if (argc != 1 || napi_get_value_external(env, args[0], (void **)&context) != napi_ok || context == NULL) {
    napi_throw_type_error(env, NULL, "Invalid GSS context");
    return NULL;
  }
  context->closed = 1;
  if (!context->busy) release_context(context);
  napi_get_undefined(env, &result);
  return result;
}

static napi_value default_realm(napi_env env, napi_callback_info info) {
  (void)info;
  napi_value result;
  napi_get_undefined(env, &result);
#ifndef __APPLE__
  krb5_context context = NULL;
  char *realm = NULL;
  if (krb5_init_context(&context) == 0) {
    if (krb5_get_default_realm(context, &realm) == 0 && realm != NULL) {
      napi_create_string_utf8(env, realm, NAPI_AUTO_LENGTH, &result);
      krb5_free_default_realm(context, realm);
    }
    krb5_free_context(context);
  }
#endif
  return result;
}

static napi_value initialize(napi_env env, napi_value exports) {
  napi_property_descriptor properties[] = {
    { "create", NULL, create_context, NULL, NULL, NULL, napi_default, NULL },
    { "run", NULL, run_context, NULL, NULL, NULL, napi_default, NULL },
    { "close", NULL, close_context, NULL, NULL, NULL, napi_default, NULL },
    { "defaultRealm", NULL, default_realm, NULL, NULL, NULL, napi_default, NULL },
  };
  napi_define_properties(env, exports, sizeof(properties) / sizeof(properties[0]), properties);
  return exports;
}

NAPI_MODULE(NODE_GYP_MODULE_NAME, initialize)
