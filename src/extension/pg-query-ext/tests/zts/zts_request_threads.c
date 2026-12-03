// usage: zts_request_threads <abs zts.ini>; proves requests work on threads that did not load the extension, a request after a parse error gives correct results, and no thread crashes when it exits after the extension is unloaded
#include <pthread.h>
#include <stdio.h>
#include <sapi/embed/php_embed.h>

#ifndef ZTS
#error This test requires a ZTS PHP embed library.
#endif

#define THREADS 8
#define REQUESTS 5

#define PARSE_ERROR \
    "(function () { try { pg_query_parse('SELEC'); return false; } " \
    "catch (\\RuntimeException $e) { return $e->getMessage() !== ''; } })()"

#define PARSE_OK \
    "pg_query_fingerprint('SELECT * FROM users WHERE id = 1') === pg_query_fingerprint('SELECT * FROM users WHERE id = 2') " \
    "&& pg_query_fingerprint('SELECT * FROM users WHERE id = 1') !== pg_query_fingerprint('SELECT * FROM orders WHERE id = 1') " \
    "&& isset(json_decode(pg_query_parse('SELECT * FROM users WHERE id = 1'), true)['stmts'][0]['stmt']['SelectStmt'])"

static int request(const char *code)
{
    int failed = 1;
    zval value;

    if (php_request_startup() == FAILURE) {
        fprintf(stderr, "php_request_startup failed\n");
        return 1;
    }

    SG(headers_sent) = 1;
    SG(request_info).no_headers = 1;
    ZVAL_UNDEF(&value);

    zend_first_try {
        if (zend_eval_string((char *) code, &value, "zts request thread") == SUCCESS && Z_TYPE(value) == IS_TRUE) {
            failed = 0;
        }
    } zend_end_try();

    zval_ptr_dtor(&value);
    php_request_shutdown(NULL);

    if (failed) {
        fprintf(stderr, "request returned false: %s\n", code);
    }

    return failed;
}

static void *serve(void *status)
{
    ts_resource(0);
    ZEND_TSRMLS_CACHE_UPDATE();

    for (int i = 0; i < REQUESTS; i++) {
        if (request(PARSE_ERROR) || request(PARSE_OK)) {
            *(int *) status = 1;
            break;
        }
    }

    ts_free_thread();

    return NULL;
}

struct lifecycle {
    int argc;
    char **argv;
    int status;
    int parsed;
    int unloaded;
    pthread_t late_worker;
    int late_worker_started;
    pthread_mutex_t lock;
    pthread_cond_t changed;
};

static void *serve_after_unload(void *arg)
{
    struct lifecycle *lifecycle = arg;

    ts_resource(0);
    ZEND_TSRMLS_CACHE_UPDATE();

    int failed = request(PARSE_OK);

    pthread_mutex_lock(&lifecycle->lock);

    if (failed) {
        lifecycle->status = 1;
    }

    lifecycle->parsed = 1;
    pthread_cond_broadcast(&lifecycle->changed);

    while (!lifecycle->unloaded) {
        pthread_cond_wait(&lifecycle->changed, &lifecycle->lock);
    }

    pthread_mutex_unlock(&lifecycle->lock);

    return NULL;
}

static void *run_engine(void *arg)
{
    struct lifecycle *lifecycle = arg;

    if (php_embed_init(lifecycle->argc, lifecycle->argv) == FAILURE) {
        fprintf(stderr, "php_embed_init failed\n");
        lifecycle->status = 1;
        return NULL;
    }

    if (pthread_create(&lifecycle->late_worker, NULL, serve_after_unload, lifecycle) != 0) {
        fprintf(stderr, "late worker failed to start\n");
        lifecycle->status = 1;
        lifecycle->parsed = 1;
    } else {
        lifecycle->late_worker_started = 1;
    }

    for (int t = 0; t < THREADS && lifecycle->status == 0; t++) {
        pthread_t thread;

        if (pthread_create(&thread, NULL, serve, &lifecycle->status) != 0 || pthread_join(thread, NULL) != 0) {
            fprintf(stderr, "thread %d failed to run\n", t);
            lifecycle->status = 1;
        }
    }

    pthread_mutex_lock(&lifecycle->lock);

    while (!lifecycle->parsed) {
        pthread_cond_wait(&lifecycle->changed, &lifecycle->lock);
    }

    pthread_mutex_unlock(&lifecycle->lock);

    php_embed_shutdown();

    pthread_mutex_lock(&lifecycle->lock);
    lifecycle->unloaded = 1;
    pthread_cond_broadcast(&lifecycle->changed);
    pthread_mutex_unlock(&lifecycle->lock);

    return NULL;
}

int main(int argc, char **argv)
{
    if (argc != 2) {
        fprintf(stderr, "usage: %s /absolute/path/to/zts.ini\n", argv[0]);
        return 1;
    }

    php_embed_module.php_ini_path_override = argv[1];
    php_embed_module.php_ini_ignore_cwd = 1;

    struct lifecycle lifecycle = {
        .argc = argc,
        .argv = argv,
        .lock = PTHREAD_MUTEX_INITIALIZER,
        .changed = PTHREAD_COND_INITIALIZER,
    };
    pthread_t engine;

    if (pthread_create(&engine, NULL, run_engine, &lifecycle) != 0 || pthread_join(engine, NULL) != 0) {
        fprintf(stderr, "engine thread failed to run\n");
        return 1;
    }

    if (lifecycle.late_worker_started && pthread_join(lifecycle.late_worker, NULL) != 0) {
        fprintf(stderr, "late worker failed to run\n");
        return 1;
    }

    if (lifecycle.status != 0) {
        return 1;
    }

    printf("%d threads x %d rounds of 2 requests passed; the engine thread and a parsing thread exited after the unload\n", THREADS, REQUESTS);

    return 0;
}
