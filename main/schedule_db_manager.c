#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "schedule_db_manager.h"

#include <errno.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <time.h>

#include "cJSON.h"
#include "esp_crt_bundle.h"
#include "esp_http_client.h"
#include "esp_log.h"
#include "esp_sqlite3.h"
#include "esp_vfs_fat.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "mbedtls/md.h"
#include "sdkconfig.h"
#include "wear_levelling.h"

#define HTTP_BUFFER_SIZE   4096
#define HTTP_JSON_MAX      32768
#define HTTP_TIMEOUT_MS    20000
#define POLL_COUNT         180
#define POLL_DELAY_MS      10000
#define WEEK_SECONDS       (7 * 24 * 60 * 60)
#define FAT_SLACK_BYTES    (64 * 1024)

#define MOUNT_POINT          "/gtfs"
#define DATABASE_PATH        MOUNT_POINT "/gtfs.db"
#define CANDIDATE_PATH       MOUNT_POINT "/gtfs.new.db"
#define DATABASE_BACKUP_PATH MOUNT_POINT "/gtfs.old.db"
#define METADATA_PATH        MOUNT_POINT "/gtfs.meta"

#define GH_REPO_URL   "https://api.github.com/repos/" CONFIG_GITHUB_OWNER "/" CONFIG_GITHUB_REPO
#define WORKFLOW_FILE "db_update.yml"
#define ARTIFACT_NAME "gtfs-" CONFIG_STOPS ".db"

#define DISPATCH_BODY \
    "{\"ref\":\"" CONFIG_GITHUB_WORKFLOW_REF "\",\"inputs\":{\"url\":\"" \
    CONFIG_GTFS_SOURCE_URL "\",\"stop-ids\":\"" CONFIG_STOPS "\"}}"

static const char *TAG = "dbfetch";
static bool storage_initialized;
static wl_handle_t storage_wl_handle = WL_INVALID_HANDLE;

typedef struct {
    const char *op;
    char *buf;
    size_t len;
    FILE *file;
    char date[40];
    char *location;
    bool failed;
} http_ctx_t;

typedef struct {
    uint64_t id;
    uint64_t run_id;
    size_t size;
    int64_t created_epoch;
} artifact_info_t;

typedef struct {
    uint64_t id;
    bool completed;
    char conclusion[24];
} workflow_run_t;

static int64_t days_from_civil(int y, unsigned m, unsigned d)
{
    y -= m <= 2;
    const int era = y / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return (int64_t)era * 146097 + doe - 719468;
}

static bool parse_utc(const char *text, const char *fmt, int64_t *epoch)
{
    struct tm tm = {0};
    if (text == NULL || strptime(text, fmt, &tm) == NULL) {
        return false;
    }
    *epoch = days_from_civil(tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday) * 86400 +
             tm.tm_hour * 3600 + tm.tm_min * 60 + tm.tm_sec;
    return true;
}

static esp_err_t http_event_handler(esp_http_client_event_t *evt)
{
    http_ctx_t *ctx = evt->user_data;
    if (ctx->failed) {
        return ESP_FAIL;
    }

    switch (evt->event_id) {
    case HTTP_EVENT_ON_HEADER:
        if (evt->header_key == NULL || evt->header_value == NULL) {
            break;
        }
        if (strcasecmp(evt->header_key, "Date") == 0) {
            strlcpy(ctx->date, evt->header_value, sizeof(ctx->date));
        } else if (strcasecmp(evt->header_key, "Location") == 0) {
            free(ctx->location);
            ctx->location = strdup(evt->header_value);
            ctx->failed = (ctx->location == NULL);
        }
        break;
    case HTTP_EVENT_ON_DATA:
        if (ctx->file != NULL) {
            if (fwrite(evt->data, 1, evt->data_len, ctx->file) != (size_t)evt->data_len) {
                ESP_LOGE(TAG, "%s: write failed (storage full?)", ctx->op);
                ctx->failed = true;
            }
        } else if (ctx->buf != NULL) {
            if (ctx->len + evt->data_len >= HTTP_JSON_MAX) {
                ESP_LOGE(TAG, "%s: response exceeds %d bytes", ctx->op, HTTP_JSON_MAX);
                ctx->failed = true;
            } else {
                memcpy(ctx->buf + ctx->len, evt->data, evt->data_len);
                ctx->len += evt->data_len;
                ctx->buf[ctx->len] = '\0';
            }
        }
        break;
    default:
        break;
    }
    return ctx->failed ? ESP_FAIL : ESP_OK;
}

static esp_err_t request(esp_http_client_method_t method, const char *url, const char *body,
                         http_ctx_t *ctx, bool github_auth, int expected_status)
{
    esp_http_client_config_t config = {
        .url = url,
        .method = method,
        .event_handler = http_event_handler,
        .user_data = ctx,
        .timeout_ms = HTTP_TIMEOUT_MS,
        .buffer_size = HTTP_BUFFER_SIZE,
        .buffer_size_tx = HTTP_BUFFER_SIZE,
        .crt_bundle_attach = esp_crt_bundle_attach,
        .disable_auto_redirect = true,
    };
    esp_http_client_handle_t client = esp_http_client_init(&config);
    if (client == NULL) {
        return ESP_ERR_NO_MEM;
    }

    esp_http_client_set_header(client, "User-Agent", "esp32-artifact-checker");
    if (github_auth) {
        esp_http_client_set_header(client, "Accept", "application/vnd.github+json");
        if (CONFIG_GITHUB_TOKEN[0] != '\0') {
            char auth[sizeof("Bearer ") + sizeof(CONFIG_GITHUB_TOKEN)];
            snprintf(auth, sizeof(auth), "Bearer %s", CONFIG_GITHUB_TOKEN);
            esp_http_client_set_header(client, "Authorization", auth);
        }
    }
    if (body != NULL) {
        esp_http_client_set_header(client, "Content-Type", "application/json");
        esp_http_client_set_post_field(client, body, (int)strlen(body));
    }

    esp_err_t err = esp_http_client_perform(client);
    int status = esp_http_client_get_status_code(client);
    esp_http_client_cleanup(client);

    if (err != ESP_OK) {
        ESP_LOGE(TAG, "%s failed: %s", ctx->op, esp_err_to_name(err));
        return err;
    }
    if (ctx->failed) {
        return ESP_FAIL;
    }
    if (status != expected_status) {
        ESP_LOGE(TAG, "%s returned HTTP %d (expected %d)", ctx->op, status, expected_status);
        return ESP_FAIL;
    }
    return ESP_OK;
}

static esp_err_t require_token(void)
{
    if (CONFIG_GITHUB_TOKEN[0] != '\0') {
        return ESP_OK;
    }
    ESP_LOGE(TAG, "This step needs a GitHub token (Actions read/write)");
    return ESP_ERR_NOT_ALLOWED;
}

static esp_err_t get_json(const char *url, const char *op, cJSON **out, int64_t *server_epoch)
{
    http_ctx_t ctx = { .op = op, .buf = malloc(HTTP_JSON_MAX) };
    if (ctx.buf == NULL) {
        return ESP_ERR_NO_MEM;
    }
    ctx.buf[0] = '\0';

    esp_err_t err = request(HTTP_METHOD_GET, url, NULL, &ctx, true, 200);
    if (err == ESP_OK && server_epoch != NULL &&
        !parse_utc(ctx.date, "%a, %d %b %Y %H:%M:%S", server_epoch)) {
        ESP_LOGE(TAG, "%s: missing or invalid Date header", op);
        err = ESP_ERR_INVALID_RESPONSE;
    }
    if (err == ESP_OK) {
        *out = cJSON_Parse(ctx.buf);
        if (*out == NULL) {
            ESP_LOGE(TAG, "%s: invalid JSON", op);
            err = ESP_ERR_INVALID_RESPONSE;
        }
    }
    free(ctx.buf);
    free(ctx.location);
    return err;
}

static esp_err_t get_latest_artifact(artifact_info_t *out, int64_t *server_epoch)
{
    cJSON *root = NULL;
    esp_err_t err = get_json(GH_REPO_URL "/actions/artifacts?name=" ARTIFACT_NAME "&per_page=1",
                             "latest artifact request", &root, server_epoch);
    if (err != ESP_OK) {
        return err;
    }

    cJSON *item = cJSON_GetArrayItem(cJSON_GetObjectItem(root, "artifacts"), 0);
    cJSON *id = cJSON_GetObjectItem(item, "id");
    cJSON *size = cJSON_GetObjectItem(item, "size_in_bytes");
    cJSON *created = cJSON_GetObjectItem(item, "created_at");
    cJSON *run_id = cJSON_GetObjectItem(cJSON_GetObjectItem(item, "workflow_run"), "id");

    if (item == NULL || cJSON_IsTrue(cJSON_GetObjectItem(item, "expired"))) {
        err = ESP_ERR_NOT_FOUND;
    } else if (!cJSON_IsNumber(id) || !cJSON_IsNumber(size) || !cJSON_IsString(created) ||
               !parse_utc(created->valuestring, "%Y-%m-%dT%H:%M:%S", &out->created_epoch)) {
        err = ESP_ERR_INVALID_RESPONSE;
    } else {
        out->id = (uint64_t)id->valuedouble;
        out->size = (size_t)size->valuedouble;
        out->run_id = cJSON_IsNumber(run_id) ? (uint64_t)run_id->valuedouble : 0;
    }
    cJSON_Delete(root);
    return err;
}

static esp_err_t get_latest_run(workflow_run_t *out)
{
    cJSON *root = NULL;
    esp_err_t err = get_json(GH_REPO_URL "/actions/workflows/" WORKFLOW_FILE
                             "/runs?per_page=1&exclude_pull_requests=true",
                             "latest workflow run request", &root, NULL);
    if (err != ESP_OK) {
        return err;
    }

    cJSON *item = cJSON_GetArrayItem(cJSON_GetObjectItem(root, "workflow_runs"), 0);
    cJSON *id = cJSON_GetObjectItem(item, "id");
    cJSON *status = cJSON_GetObjectItem(item, "status");
    cJSON *conclusion = cJSON_GetObjectItem(item, "conclusion");

    if (item == NULL) {
        err = ESP_ERR_NOT_FOUND;
    } else if (!cJSON_IsNumber(id) || !cJSON_IsString(status)) {
        err = ESP_ERR_INVALID_RESPONSE;
    } else {
        out->id = (uint64_t)id->valuedouble;
        out->completed = strcmp(status->valuestring, "completed") == 0;
        snprintf(out->conclusion, sizeof(out->conclusion), "%s",
                 cJSON_IsString(conclusion) ? conclusion->valuestring : "");
    }
    cJSON_Delete(root);
    return err;
}

static esp_err_t dispatch_workflow(void)
{
    esp_err_t err = require_token();
    if (err != ESP_OK) {
        return err;
    }
    http_ctx_t ctx = { .op = "workflow dispatch request" };
    return request(HTTP_METHOD_POST,
                   GH_REPO_URL "/actions/workflows/" WORKFLOW_FILE "/dispatches",
                   DISPATCH_BODY, &ctx, true, 204);
}

static esp_err_t refresh_artifact(artifact_info_t *artifact)
{
    workflow_run_t previous = {0};
    esp_err_t err = get_latest_run(&previous);
    if (err != ESP_OK && err != ESP_ERR_NOT_FOUND) {
        return err;
    }

    ESP_LOGI(TAG, "Dispatching the GitHub database workflow");
    err = dispatch_workflow();
    if (err != ESP_OK) {
        return err;
    }

    for (int attempt = 0; attempt < POLL_COUNT; ++attempt) {
        vTaskDelay(pdMS_TO_TICKS(POLL_DELAY_MS));
        if (attempt % 6 == 0) {
            ESP_LOGI(TAG, "Waiting for workflow (check %d/%d)", attempt + 1, POLL_COUNT);
        }

        workflow_run_t run = {0};
        err = get_latest_run(&run);
        if (err == ESP_ERR_NOT_FOUND) {
            continue;
        }
        if (err != ESP_OK) {
            return err;
        }
        if (run.id == previous.id || !run.completed) {
            continue;
        }
        if (strcmp(run.conclusion, "success") != 0) {
            ESP_LOGE(TAG, "Workflow %" PRIu64 " concluded: %s", run.id,
                     run.conclusion[0] ? run.conclusion : "unknown");
            return ESP_FAIL;
        }

        err = get_latest_artifact(artifact, NULL);
        if (err == ESP_OK && artifact->run_id == run.id) {
            ESP_LOGI(TAG, "Workflow %" PRIu64 " published artifact %" PRIu64, run.id, artifact->id);
            return ESP_OK;
        }
        if (err != ESP_OK && err != ESP_ERR_NOT_FOUND) {
            return err;
        }
    }

    ESP_LOGE(TAG, "Timed out waiting for the database workflow");
    return ESP_ERR_TIMEOUT;
}

static esp_err_t hash_file(const char *path, uint8_t digest[32])
{
    const mbedtls_md_info_t *info = mbedtls_md_info_from_type(MBEDTLS_MD_SHA256);
    if (info == NULL) {
        return ESP_ERR_NOT_SUPPORTED;
    }
    mbedtls_md_context_t context;
    mbedtls_md_init(&context);
    int rc = mbedtls_md_setup(&context, info, 0);
    if (rc == 0) {
        rc = mbedtls_md_starts(&context);
    }
    FILE *file = rc == 0 ? fopen(path, "rb") : NULL;
    if (rc == 0 && file == NULL) {
        rc = -1;
    }
    uint8_t buffer[4096];
    while (rc == 0) {
        size_t length = fread(buffer, 1, sizeof(buffer), file);
        if (length > 0) {
            rc = mbedtls_md_update(&context, buffer, length);
        }
        if (length < sizeof(buffer)) {
            if (ferror(file)) {
                rc = -1;
            }
            break;
        }
    }
    if (rc == 0) {
        rc = mbedtls_md_finish(&context, digest);
    }
    if (file != NULL) {
        fclose(file);
    }
    mbedtls_md_free(&context);
    return rc == 0 ? ESP_OK : ESP_FAIL;
}

static void digest_to_hex(const uint8_t digest[32], char hex[65])
{
    for (size_t i = 0; i < 32; ++i) {
        snprintf(hex + i * 2, 3, "%02x", digest[i]);
    }
}

static bool load_metadata(uint64_t *id, char hex[65])
{
    unsigned long long value = 0;
    FILE *f = fopen(METADATA_PATH, "r");
    if (f == NULL) {
        return false;
    }
    bool ok = fscanf(f, "%llu %64s", &value, hex) == 2 && strlen(hex) == 64;
    fclose(f);
    *id = value;
    return ok;
}

static esp_err_t save_metadata(uint64_t id, const uint8_t digest[32])
{
    char hex[65];
    digest_to_hex(digest, hex);

    FILE *f = fopen(METADATA_PATH, "w");
    if (f == NULL) {
        return ESP_FAIL;
    }
    bool failed = fprintf(f, "%llu %s\n", (unsigned long long)id, hex) < 0;
    if (fclose(f) != 0) {
        failed = true;
    }
    return failed ? ESP_FAIL : ESP_OK;
}

static bool database_matches_artifact(uint64_t artifact_id)
{
    uint64_t stored_id;
    char stored_hex[65] = {0};
    if (!load_metadata(&stored_id, stored_hex) || stored_id != artifact_id) {
        return false;
    }

    uint8_t digest[32];
    char hex[65];
    if (hash_file(DATABASE_PATH, digest) != ESP_OK) {
        return false;
    }
    digest_to_hex(digest, hex);
    return strcmp(hex, stored_hex) == 0;
}

static bool has_sqlite_header(const char *path)
{
    char magic[16];
    FILE *f = fopen(path, "rb");
    if (f == NULL) {
        return false;
    }
    size_t n = fread(magic, 1, sizeof(magic), f);
    fclose(f);
    return n == sizeof(magic) && memcmp(magic, "SQLite format 3", 16) == 0;
}

esp_err_t initialize_storage(void)
{
    if (storage_initialized) {
        return ESP_OK;
    }

    const esp_vfs_fat_mount_config_t config = {
        .max_files = 4,
        .format_if_mount_failed = true,
        .allocation_unit_size = CONFIG_WL_SECTOR_SIZE,
    };
    esp_err_t err = esp_vfs_fat_spiflash_mount_rw_wl(MOUNT_POINT, "gtfsdb", &config,
                                                     &storage_wl_handle);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Failed to mount the database partition: %s", esp_err_to_name(err));
        return err;
    }
    remove(CANDIDATE_PATH);

    struct stat st;
    if (stat(DATABASE_PATH, &st) != 0 && stat(DATABASE_BACKUP_PATH, &st) == 0) {
        if (rename(DATABASE_BACKUP_PATH, DATABASE_PATH) != 0) {
            ESP_LOGE(TAG, "Failed to restore the previous database: %s", strerror(errno));
            return ESP_FAIL;
        }
        ESP_LOGW(TAG, "Restored the previous database after an interrupted update");
    }

    err = esp_sqlite3_init();
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Failed to initialize SQLite: %s", esp_err_to_name(err));
        return err;
    }
    storage_initialized = true;
    return ESP_OK;
}

static void make_room(size_t needed)
{
    uint64_t total = 0, free_bytes = 0;
    if (esp_vfs_fat_info(MOUNT_POINT, &total, &free_bytes) == ESP_OK &&
        free_bytes < (uint64_t)needed + FAT_SLACK_BYTES) {
        ESP_LOGW(TAG, "Not enough space for two copies; deleting the stored database first");
        remove(DATABASE_PATH);
        remove(DATABASE_BACKUP_PATH);
        remove(METADATA_PATH);
    }
}

static esp_err_t download_to_file(const char *url, const char *path)
{
    FILE *f = fopen(path, "wb");
    if (f == NULL) {
        ESP_LOGE(TAG, "Cannot create %s", path);
        return ESP_FAIL;
    }
    setvbuf(f, NULL, _IOFBF, 4096);

    http_ctx_t ctx = { .op = "database download", .file = f };
    esp_err_t err = request(HTTP_METHOD_GET, url, NULL, &ctx, false, 200);
    if (fclose(f) != 0 && err == ESP_OK) {
        err = ESP_FAIL;
    }
    if (err != ESP_OK) {
        remove(path);
    }
    return err;
}

static esp_err_t replace_database_if_changed(uint64_t artifact_id)
{
    uint8_t candidate_digest[32];
    esp_err_t err = hash_file(CANDIDATE_PATH, candidate_digest);
    if (err != ESP_OK) {
        return err;
    }

    uint8_t current_digest[32];
    if (hash_file(DATABASE_PATH, current_digest) == ESP_OK &&
        memcmp(candidate_digest, current_digest, sizeof(candidate_digest)) == 0) {
        ESP_LOGI(TAG, "Stored SQLite database matches the latest GitHub artifact");
        remove(CANDIDATE_PATH);
        return save_metadata(artifact_id, candidate_digest);
    }

    if (!has_sqlite_header(CANDIDATE_PATH)) {
        ESP_LOGE(TAG, "Downloaded artifact is not a SQLite database");
        return ESP_ERR_INVALID_RESPONSE;
    }

    remove(DATABASE_BACKUP_PATH);
    errno = 0;
    bool had_previous_database = (rename(DATABASE_PATH, DATABASE_BACKUP_PATH) == 0);
    if (!had_previous_database && errno != ENOENT) {
        ESP_LOGE(TAG, "Cannot preserve the existing database: %s", strerror(errno));
        return ESP_FAIL;
    }
    if (rename(CANDIDATE_PATH, DATABASE_PATH) != 0) {
        ESP_LOGE(TAG, "Cannot install the downloaded database: %s", strerror(errno));
        if (had_previous_database) {
            rename(DATABASE_BACKUP_PATH, DATABASE_PATH);
        }
        return ESP_FAIL;
    }
    if (had_previous_database) {
        remove(DATABASE_BACKUP_PATH);
    }
    ESP_LOGI(TAG, "Installed the latest SQLite database from GitHub");
    return save_metadata(artifact_id, candidate_digest);
}

static esp_err_t download_and_install(const artifact_info_t *artifact)
{
    esp_err_t err = require_token();
    if (err != ESP_OK) {
        return err;
    }

    char url[256];
    snprintf(url, sizeof(url), GH_REPO_URL "/actions/artifacts/%" PRIu64 "/zip", artifact->id);
    http_ctx_t redirect = { .op = "artifact redirect request" };
    err = request(HTTP_METHOD_GET, url, NULL, &redirect, true, 302);
    if (err == ESP_OK &&
        (redirect.location == NULL || strncmp(redirect.location, "https://", 8) != 0)) {
        ESP_LOGE(TAG, "Artifact redirect missing or not HTTPS");
        err = ESP_ERR_INVALID_RESPONSE;
    }
    if (err == ESP_OK) {
        make_room(artifact->size);
        ESP_LOGI(TAG, "Downloading artifact %" PRIu64 " (%u bytes)", artifact->id,
                 (unsigned)artifact->size);
        err = download_to_file(redirect.location, CANDIDATE_PATH);
    }
    free(redirect.location);
    if (err != ESP_OK) {
        return err;
    }

    err = replace_database_if_changed(artifact->id);
    remove(CANDIDATE_PATH);
    return err;
}

static esp_err_t update_database(void)
{
    ESP_LOGI(TAG, "Starting GitHub artifact check for stops %s", CONFIG_STOPS);

    artifact_info_t artifact = {0};
    int64_t server_epoch = 0;
    esp_err_t err = get_latest_artifact(&artifact, &server_epoch);
    bool stale;
    if (err == ESP_ERR_NOT_FOUND) {
        ESP_LOGI(TAG, "No usable GTFS artifact found; requesting a fresh one");
        stale = true;
    } else if (err == ESP_OK) {
        stale = (server_epoch - artifact.created_epoch) > WEEK_SECONDS;
        ESP_LOGI(TAG, "Latest GTFS artifact is %s than seven days old",
                 stale ? "more" : "less");
    } else {
        return err;
    }

    if (stale) {
        err = refresh_artifact(&artifact);
        if (err != ESP_OK) {
            return err;
        }
    }

    struct stat st;
    if (stat(DATABASE_PATH, &st) == 0 && database_matches_artifact(artifact.id)) {
        ESP_LOGI(TAG, "Stored database matches the latest GitHub artifact");
        return ESP_OK;
    }
    return download_and_install(&artifact);
}

void check_github_artifact_task(void *pvParameters)
{
    (void)pvParameters;
    esp_err_t err = update_database();
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Database update failed: %s", esp_err_to_name(err));
    }
    vTaskDelete(NULL);
}

esp_err_t schedule_db_manager_open_database(esp_sqlite3_t **out_db)
{
    if (out_db == NULL) {
        return ESP_ERR_INVALID_ARG;
    }

    esp_sqlite3_config_t config;
    esp_sqlite3_config_init(&config);
    config.path = DATABASE_PATH;
    config.read_only = true;
    config.create = false;
    config.query_only = true;
    return esp_sqlite3_open(&config, out_db);
}