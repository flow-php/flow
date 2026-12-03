/**
 * PHP pg_query extension implementation
 *
 * Provides PostgreSQL query parsing capabilities using libpg_query
 *
 * @link https://github.com/flow-php/flow
 */

#ifdef HAVE_CONFIG_H
#include "config.h"
#endif

#include <string.h>

#ifdef COMPILE_DL_PG_QUERY
#include <dlfcn.h>
#endif

#include "php.h"
#include "php_ini.h"
#include "ext/standard/info.h"
#include "php_pg_query.h"
#include "pg_query.h"
#include "postgres_deparse.h"
#include "zend_exceptions.h"
#include "ext/spl/spl_exceptions.h"

#include "pg_query_arginfo.h"

// exported by libpg_query.a, declared only in its internal header; pg_query_free_deparse_comments_result() skips the error
void pg_query_free_error(PgQueryError *error);

zend_module_entry pg_query_module_entry = {
    STANDARD_MODULE_HEADER,
    PHP_PG_QUERY_EXTNAME,
    ext_functions,
    PHP_MINIT(pg_query),
    PHP_MSHUTDOWN(pg_query),
    PHP_RINIT(pg_query),
    PHP_RSHUTDOWN(pg_query),
    PHP_MINFO(pg_query),
    PHP_PG_QUERY_VERSION,
    STANDARD_MODULE_PROPERTIES
};

#ifdef COMPILE_DL_PG_QUERY
#ifdef ZTS
ZEND_TSRMLS_CACHE_DEFINE()
#endif
ZEND_GET_MODULE(pg_query)
#endif

PHP_MINIT_FUNCTION(pg_query)
{
#ifdef COMPILE_DL_PG_QUERY
    Dl_info self;

    /* libpg_query registers a per-thread key destructor in this library; it must stay mapped until every thread exits */
    if (dladdr((void *) zm_startup_pg_query, &self) == 0 || dlopen(self.dli_fname, RTLD_NOW | RTLD_NODELETE) == NULL) {
        return FAILURE;
    }
#endif

    pg_query_init();

    /* Parse mode constants */
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_DEFAULT", 0, CONST_CS | CONST_PERSISTENT);
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_TYPE_NAME", 1 << 0, CONST_CS | CONST_PERSISTENT);
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_PLPGSQL_EXPR", 1 << 1, CONST_CS | CONST_PERSISTENT);
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_PLPGSQL_ASSIGN1", 1 << 2, CONST_CS | CONST_PERSISTENT);
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_PLPGSQL_ASSIGN2", 1 << 3, CONST_CS | CONST_PERSISTENT);
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_PLPGSQL_ASSIGN3", 1 << 4, CONST_CS | CONST_PERSISTENT);

    /* GUC option flags */
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_OPTS_DISABLE_BACKSLASH_QUOTE", 1 << 5, CONST_CS | CONST_PERSISTENT);
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_OPTS_DISABLE_STANDARD_CONFORMING_STRINGS", 1 << 6, CONST_CS | CONST_PERSISTENT);
    REGISTER_LONG_CONSTANT("PG_QUERY_PARSE_OPTS_DISABLE_ESCAPE_STRING_WARNING", 1 << 7, CONST_CS | CONST_PERSISTENT);

    return SUCCESS;
}

PHP_MSHUTDOWN_FUNCTION(pg_query)
{
    /* No pg_query_exit(): it frees only the calling thread's context and never resets its per-thread guard, so a later engine startup on this thread crashes */
    return SUCCESS;
}

PHP_RINIT_FUNCTION(pg_query)
{
#if defined(ZTS) && defined(COMPILE_DL_PG_QUERY)
    ZEND_TSRMLS_CACHE_UPDATE();
#endif
    return SUCCESS;
}

PHP_RSHUTDOWN_FUNCTION(pg_query)
{
    return SUCCESS;
}

PHP_MINFO_FUNCTION(pg_query)
{
    php_info_print_table_start();
    php_info_print_table_header(2, "pg_query support", "enabled");
    php_info_print_table_row(2, "Version", PHP_PG_QUERY_VERSION);
    php_info_print_table_row(2, "libpg_query version", "18.0.0");
    php_info_print_table_end();
}

PHP_FUNCTION(pg_query_parse)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryParseResult result = pg_query_parse(sql);

    if (result.error) {
        char error_msg[1024];
        int cursor_pos = result.error->cursorpos;

        if (result.error->message) {
            strncpy(error_msg, result.error->message, sizeof(error_msg) - 1);
            error_msg[sizeof(error_msg) - 1] = '\0';
        } else {
            strcpy(error_msg, "Unknown parse error");
        }

        pg_query_free_parse_result(result);

        zend_throw_exception_ex(spl_ce_RuntimeException, cursor_pos, "%s", error_msg);
        RETURN_THROWS();
    }

    if (result.parse_tree == NULL) {
        pg_query_free_parse_result(result);
        zend_throw_exception(spl_ce_RuntimeException, "libpg_query returned NULL parse tree", 0);
        RETURN_THROWS();
    }

    zend_string *json = zend_string_init(result.parse_tree, strlen(result.parse_tree), 0);
    pg_query_free_parse_result(result);

    RETURN_STR(json);
}

PHP_FUNCTION(pg_query_parse_protobuf)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryProtobufParseResult result = pg_query_parse_protobuf(sql);

    if (result.error) {
        char error_msg[1024];
        int cursor_pos = result.error->cursorpos;

        if (result.error->message) {
            strncpy(error_msg, result.error->message, sizeof(error_msg) - 1);
            error_msg[sizeof(error_msg) - 1] = '\0';
        } else {
            strcpy(error_msg, "Unknown parse error");
        }

        pg_query_free_protobuf_parse_result(result);

        zend_throw_exception_ex(spl_ce_RuntimeException, cursor_pos, "%s", error_msg);
        RETURN_THROWS();
    }

    zend_string *protobuf_data = NULL;
    if (result.parse_tree.len > 0 && result.parse_tree.data != NULL) {
        protobuf_data = zend_string_init(result.parse_tree.data, result.parse_tree.len, 0);
    } else {
        protobuf_data = zend_string_init("", 0, 0);
    }

    pg_query_free_protobuf_parse_result(result);

    RETURN_STR(protobuf_data);
}

PHP_FUNCTION(pg_query_fingerprint)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryFingerprintResult result = pg_query_fingerprint(sql);

    if (result.error) {
        pg_query_free_fingerprint_result(result);
        RETURN_FALSE;
    }

    if (result.fingerprint_str == NULL) {
        pg_query_free_fingerprint_result(result);
        RETURN_FALSE;
    }

    zend_string *fingerprint = zend_string_init(result.fingerprint_str,
                                                strlen(result.fingerprint_str), 0);
    pg_query_free_fingerprint_result(result);

    RETURN_STR(fingerprint);
}

PHP_FUNCTION(pg_query_normalize)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryNormalizeResult result = pg_query_normalize(sql);

    if (result.error) {
        pg_query_free_normalize_result(result);
        RETURN_FALSE;
    }

    if (result.normalized_query == NULL) {
        pg_query_free_normalize_result(result);
        RETURN_FALSE;
    }

    zend_string *normalized = zend_string_init(result.normalized_query,
                                              strlen(result.normalized_query), 0);
    pg_query_free_normalize_result(result);

    RETURN_STR(normalized);
}

PHP_FUNCTION(pg_query_normalize_utility)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryNormalizeResult result = pg_query_normalize_utility(sql);

    if (result.error) {
        pg_query_free_normalize_result(result);
        RETURN_FALSE;
    }

    if (result.normalized_query == NULL) {
        pg_query_free_normalize_result(result);
        RETURN_FALSE;
    }

    zend_string *normalized = zend_string_init(result.normalized_query,
                                              strlen(result.normalized_query), 0);
    pg_query_free_normalize_result(result);

    RETURN_STR(normalized);
}

PHP_FUNCTION(pg_query_parse_plpgsql)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryPlpgsqlParseResult result = pg_query_parse_plpgsql(sql);

    if (result.error) {
        char error_msg[1024];

        if (result.error->message) {
            strncpy(error_msg, result.error->message, sizeof(error_msg) - 1);
            error_msg[sizeof(error_msg) - 1] = '\0';
        } else {
            strcpy(error_msg, "PL/pgSQL parse error");
        }

        pg_query_free_plpgsql_parse_result(result);

        zend_throw_exception(spl_ce_RuntimeException, error_msg, 0);
        RETURN_THROWS();
    }

    if (result.plpgsql_funcs == NULL) {
        pg_query_free_plpgsql_parse_result(result);
        zend_throw_exception(spl_ce_RuntimeException, "libpg_query returned NULL PL/pgSQL result", 0);
        RETURN_THROWS();
    }

    zend_string *json = zend_string_init(result.plpgsql_funcs,
                                        strlen(result.plpgsql_funcs), 0);
    pg_query_free_plpgsql_parse_result(result);

    RETURN_STR(json);
}

PHP_FUNCTION(pg_query_split)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQuerySplitResult result = pg_query_split_with_scanner(sql);

    if (result.error) {
        char error_msg[1024];

        if (result.error->message) {
            strncpy(error_msg, result.error->message, sizeof(error_msg) - 1);
            error_msg[sizeof(error_msg) - 1] = '\0';
        } else {
            strcpy(error_msg, "Split error");
        }

        pg_query_free_split_result(result);

        zend_throw_exception(spl_ce_RuntimeException, error_msg, 0);
        RETURN_THROWS();
    }

    array_init(return_value);

    for (int i = 0; i < result.n_stmts; i++) {
        if (result.stmts[i] == NULL) {
            continue;
        }

        int stmt_location = result.stmts[i]->stmt_location;
        int stmt_len = result.stmts[i]->stmt_len;

        if (stmt_location < 0 || (size_t)stmt_location > sql_len) {
            continue;
        }

        if (stmt_len == 0 && i == result.n_stmts - 1) {
            stmt_len = sql_len - stmt_location;
        }

        if (stmt_len < 0 || (size_t)(stmt_location + stmt_len) > sql_len) {
            stmt_len = sql_len - stmt_location;
        }

        zend_string *stmt = zend_string_init(sql + stmt_location, stmt_len, 0);
        add_next_index_str(return_value, stmt);
    }

    pg_query_free_split_result(result);
}

PHP_FUNCTION(pg_query_scan)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryScanResult result = pg_query_scan(sql);

    if (result.error) {
        char error_msg[1024];

        if (result.error->message) {
            strncpy(error_msg, result.error->message, sizeof(error_msg) - 1);
            error_msg[sizeof(error_msg) - 1] = '\0';
        } else {
            strcpy(error_msg, "Scan error");
        }

        pg_query_free_scan_result(result);

        zend_throw_exception(spl_ce_RuntimeException, error_msg, 0);
        RETURN_THROWS();
    }

    zend_string *protobuf_data = NULL;
    if (result.pbuf.len > 0 && result.pbuf.data != NULL) {
        protobuf_data = zend_string_init(result.pbuf.data, result.pbuf.len, 0);
    } else {
        protobuf_data = zend_string_init("", 0, 0);
    }

    pg_query_free_scan_result(result);

    RETURN_STR(protobuf_data);
}

PHP_FUNCTION(pg_query_deparse)
{
    char *protobuf;
    size_t protobuf_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(protobuf, protobuf_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryProtobuf pbuf;
    pbuf.data = protobuf;
    pbuf.len = protobuf_len;

    PgQueryDeparseResult result = pg_query_deparse_protobuf(pbuf);

    if (result.error) {
        char error_msg[1024];

        if (result.error->message) {
            strncpy(error_msg, result.error->message, sizeof(error_msg) - 1);
            error_msg[sizeof(error_msg) - 1] = '\0';
        } else {
            strcpy(error_msg, "Deparse error");
        }

        pg_query_free_deparse_result(result);

        zend_throw_exception(spl_ce_RuntimeException, error_msg, 0);
        RETURN_THROWS();
    }

    if (result.query == NULL) {
        pg_query_free_deparse_result(result);
        zend_throw_exception(spl_ce_RuntimeException, "libpg_query returned NULL deparse result", 0);
        RETURN_THROWS();
    }

    zend_string *sql = zend_string_init(result.query, strlen(result.query), 0);
    pg_query_free_deparse_result(result);

    RETURN_STR(sql);
}

PHP_FUNCTION(pg_query_deparse_opts)
{
    char *protobuf;
    size_t protobuf_len;
    bool pretty_print = false;
    zend_long indent_size = 4;
    zend_long max_line_length = 80;
    bool trailing_newline = false;
    bool commas_start_of_line = false;
    char *comments_from = NULL;
    size_t comments_from_len = 0;

    ZEND_PARSE_PARAMETERS_START(1, 7)
        Z_PARAM_STRING(protobuf, protobuf_len)
        Z_PARAM_OPTIONAL
        Z_PARAM_BOOL(pretty_print)
        Z_PARAM_LONG(indent_size)
        Z_PARAM_LONG(max_line_length)
        Z_PARAM_BOOL(trailing_newline)
        Z_PARAM_BOOL(commas_start_of_line)
        Z_PARAM_STRING_OR_NULL(comments_from, comments_from_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryDeparseCommentsResult comments = {0};

    if (comments_from != NULL) {
        comments = pg_query_deparse_comments_for_query(comments_from);

        if (comments.error) {
            char error_msg[1024];

            if (comments.error->message) {
                strncpy(error_msg, comments.error->message, sizeof(error_msg) - 1);
                error_msg[sizeof(error_msg) - 1] = '\0';
            } else {
                strcpy(error_msg, "Comment scan error");
            }

            pg_query_free_error(comments.error);
            pg_query_free_deparse_comments_result(comments);

            zend_throw_exception(spl_ce_RuntimeException, error_msg, 0);
            RETURN_THROWS();
        }

        for (size_t i = 0; i < comments.comment_count; i++) {
            // a `--` comment ends at the newline, so a node placed after it on the same line becomes comment text
            if (strncmp(comments.comments[i]->str, "--", 2) == 0 && comments.comments[i]->newlines_after_comment < 1) {
                comments.comments[i]->newlines_after_comment = 1;
            }
        }
    }

    PgQueryProtobuf pbuf;
    pbuf.data = protobuf;
    pbuf.len = protobuf_len;

    struct PostgresDeparseOpts opts = {0};
    opts.comments = comments.comments;
    opts.comment_count = comments.comment_count;
    opts.pretty_print = pretty_print;
    opts.indent_size = (int)indent_size;
    opts.max_line_length = (int)max_line_length;
    opts.trailing_newline = trailing_newline;
    opts.commas_start_of_line = commas_start_of_line;

    PgQueryDeparseResult result = pg_query_deparse_protobuf_opts(pbuf, opts);
    pg_query_free_deparse_comments_result(comments);

    if (result.error) {
        char error_msg[1024];

        if (result.error->message) {
            strncpy(error_msg, result.error->message, sizeof(error_msg) - 1);
            error_msg[sizeof(error_msg) - 1] = '\0';
        } else {
            strcpy(error_msg, "Deparse error");
        }

        pg_query_free_deparse_result(result);

        zend_throw_exception(spl_ce_RuntimeException, error_msg, 0);
        RETURN_THROWS();
    }

    if (result.query == NULL) {
        pg_query_free_deparse_result(result);
        zend_throw_exception(spl_ce_RuntimeException, "libpg_query returned NULL deparse result", 0);
        RETURN_THROWS();
    }

    zend_string *formatted_sql = zend_string_init(result.query, strlen(result.query), 0);
    pg_query_free_deparse_result(result);

    RETURN_STR(formatted_sql);
}

PHP_FUNCTION(pg_query_summary)
{
    char *sql;
    size_t sql_len;
    zend_long options = 0;
    zend_long truncate_limit = 0;

    ZEND_PARSE_PARAMETERS_START(1, 3)
        Z_PARAM_STRING(sql, sql_len)
        Z_PARAM_OPTIONAL
        Z_PARAM_LONG(options)
        Z_PARAM_LONG(truncate_limit)
    ZEND_PARSE_PARAMETERS_END();

    PgQuerySummaryParseResult result = pg_query_summary(sql, (int)options, (int)truncate_limit);

    if (result.error) {
        char error_msg[1024];
        int cursor_pos = result.error->cursorpos;

        if (result.error->message) {
            strncpy(error_msg, result.error->message, sizeof(error_msg) - 1);
            error_msg[sizeof(error_msg) - 1] = '\0';
        } else {
            strcpy(error_msg, "Summary parse error");
        }

        pg_query_free_summary_parse_result(result);

        zend_throw_exception_ex(spl_ce_RuntimeException, cursor_pos, "%s", error_msg);
        RETURN_THROWS();
    }

    zend_string *protobuf_data = NULL;
    if (result.summary.len > 0 && result.summary.data != NULL) {
        protobuf_data = zend_string_init(result.summary.data, result.summary.len, 0);
    } else {
        protobuf_data = zend_string_init("", 0, 0);
    }

    pg_query_free_summary_parse_result(result);

    RETURN_STR(protobuf_data);
}

PHP_FUNCTION(pg_query_is_utility_stmt)
{
    char *sql;
    size_t sql_len;

    ZEND_PARSE_PARAMETERS_START(1, 1)
        Z_PARAM_STRING(sql, sql_len)
    ZEND_PARSE_PARAMETERS_END();

    PgQueryIsUtilityResult result = pg_query_is_utility_stmt(sql);

    if (result.error) {
        pg_query_free_is_utility_result(result);
        RETURN_FALSE;
    }

    bool has_utility = false;
    if (result.items != NULL) {
        for (int i = 0; i < result.length; i++) {
            if (result.items[i]) {
                has_utility = true;
                break;
            }
        }
    }

    pg_query_free_is_utility_result(result);
    RETURN_BOOL(has_utility);
}
