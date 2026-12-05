#include "schedule_db_manager.h"

#include <errno.h>
#include <stdio.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>

#include "esp_crt_bundle.h"
#include "esp_http_client.h"
#include "esp_log.h"
#include "esp_sqlite3.h"
#include "esp_vfs_fat.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "mbedtls/md.h"
#include "sdkconfig.h"
#include "cJSON.h"
#include "wear_levelling.h"

#define HTTP_RESPONSE_BUF_SIZE 32768
#define HTTP_REQUEST_BUFFER_SIZE 4096
#define HTTP_TIMEOUT_MS 20000
#define ARTIFACT_POLL_COUNT 180
#define ARTIFACT_POLL_DELAY_MS 10000
#define WEEK_SECONDS (7 * 24 * 60 * 60)
#define CANDIDATE_DATABASE_PATH "/gtfs/gtfs.new.db"
#define DATABASE_PATH "/gtfs/gtfs.db"
#define DATABASE_BACKUP_PATH "/gtfs/gtfs.old.db"
#define DATABASE_METADATA_PATH "/gtfs/gtfs.meta"

static const char *TAG = "dbfetch";
static bool storage_initialized;
static bool storage_full;
static wl_handle_t storage_wl_handle = WL_INVALID_HANDLE;
static char api_response[HTTP_RESPONSE_BUF_SIZE];

typedef struct {
    char *response;
    size_t response_len;
    size_t response_capacity;
    FILE *download_file;
    const char *operation;
    char server_date[40];
    char redirect_location[HTTP_REQUEST_BUFFER_SIZE];
    bool failed;
} http_context_t;

typedef struct {
    uint64_t artifact_id;
    uint64_t workflow_run_id;
    int64_t workflow_run_epoch;
} artifact_info_t;

typedef struct {
    uint64_t id;
    char status[24];
    char conclusion[24];
} workflow_run_t;

static void record_storage_full(void)
{
    if (errno == ENOSPC) {
        storage_full = true;
    }
}

static int64_t civil_days_since_epoch(int year, unsigned month, unsigned day)
{
    year -= month <= 2;
    const int era = (year >= 0 ? year : year - 399) / 400;
    const unsigned year_of_era = (unsigned)(year - era * 400);
    const unsigned adjusted_month = month > 2 ? month - 3 : month + 9;
    const unsigned day_of_year =
        (153 * adjusted_month + 2) / 5 + day - 1;
    const unsigned day_of_era =
        year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    return (int64_t)era * 146097 + day_of_era - 719468;
}

static int64_t to_epoch(int year, int month, int day, int hour, int minute, int second)
{
    return civil_days_since_epoch(year, (unsigned)month, (unsigned)day) * 86400 +
           hour * 3600 + minute * 60 + second;
}

static bool parse_iso8601(const char *text, int64_t *epoch)
{
    int year, month, day, hour, minute, second;
    if (text == NULL ||
        sscanf(text, "%4d-%2d-%2dT%2d:%2d:%2d",
               &year, &month, &day, &hour, &minute, &second) != 6 ||
        year < 1970 || month < 1 || month > 12 || day < 1 || day > 31 ||
        hour < 0 || hour > 23 || minute < 0 || minute > 59 ||
        second < 0 || second > 60) {
        return false;
    }

    *epoch = to_epoch(year, month, day, hour, minute, second);
    return true;
}

static bool parse_http_date(const char *text, int64_t *epoch)
{
    static const char *months[] = {
        "Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"
    };
    char month_name[4] = {0};
    int day, year, hour, minute, second;
    if (text == NULL ||
        sscanf(text, "%*3s, %d %3s %d %d:%d:%d",
               &day, month_name, &year, &hour, &minute, &second) != 6) {
        return false;
    }

    int month;
    for (month = 0; month < 12; ++month) {
        if (strcmp(month_name, months[month]) == 0) {
            break;
        }
    }
    if (month == 12 || day < 1 || day > 31 || hour < 0 || hour > 23 ||
        minute < 0 || minute > 59 || second < 0 || second > 60) {
        return false;
    }

    *epoch = to_epoch(year, month + 1, day, hour, minute, second);
    return true;
}

static esp_err_t http_event_handler(esp_http_client_event_t *event)
{
    http_context_t *context = event->user_data;
    if (context->failed) {
        return ESP_FAIL;
    }

    switch (event->event_id) {
    case HTTP_EVENT_ON_HEADER:
        if (event->header_key != NULL && event->header_value != NULL &&
            strcasecmp(event->header_key, "Date") == 0) {
            snprintf(context->server_date, sizeof(context->server_date),
                     "%s", event->header_value);
        } else if (event->header_key != NULL && event->header_value != NULL &&
                   strcasecmp(event->header_key, "Location") == 0) {
            int length = snprintf(context->redirect_location,
                                  sizeof(context->redirect_location), "%s",
                                  event->header_value);
            if (length < 0 || (size_t)length >= sizeof(context->redirect_location)) {
                ESP_LOGE(TAG, "%s: artifact redirect URL exceeds supported length",
                         context->operation);
                context->failed = true;
            }
        }
        break;
    case HTTP_EVENT_ON_DATA:
        if (context->download_file != NULL) {
            errno = 0;
            size_t bytes_written = fwrite(event->data, 1, event->data_len,
                                          context->download_file);
            if (bytes_written != (size_t)event->data_len) {
                int write_errno = errno;
                record_storage_full();
                ESP_LOGE(TAG, "%s: short write storing HTTP download (%u/%u bytes, errno=%d: %s)",
                         context->operation, (unsigned)bytes_written,
                         (unsigned)event->data_len,
                         write_errno,
                         write_errno == 0 ? "no errno reported" : strerror(write_errno));
                context->failed = true;
                return ESP_FAIL;
            }
        } else if (context->response != NULL) {
            size_t data_len = (size_t)event->data_len;
            if (context->response_len >= context->response_capacity ||
                data_len >= context->response_capacity - context->response_len) {
                ESP_LOGE(TAG, "%s: HTTP response exceeds buffer capacity (used=%u, incoming=%u, capacity=%u)",
                         context->operation, (unsigned)context->response_len,
                         (unsigned)data_len,
                         (unsigned)context->response_capacity);
                context->failed = true;
                return ESP_ERR_NO_MEM;
            }
            memcpy(context->response + context->response_len, event->data, data_len);
            context->response_len += data_len;
            context->response[context->response_len] = '\0';
        }
        break;
    default:
        break;
    }
    return ESP_OK;
}

static esp_err_t perform_request(esp_http_client_method_t method,
                                const char *url,
                                const char *body,
                                http_context_t *context,
                                bool include_token,
                                int expected_status)
{
    esp_http_client_config_t config = {
        .url = url,
        .event_handler = http_event_handler,
        .user_data = context,
        .method = method,
        .timeout_ms = HTTP_TIMEOUT_MS,
        .buffer_size_tx = HTTP_REQUEST_BUFFER_SIZE,
        .crt_bundle_attach = esp_crt_bundle_attach,
        .disable_auto_redirect = true,
    };
    esp_http_client_handle_t client = esp_http_client_init(&config);
    if (client == NULL) {
        return ESP_ERR_NO_MEM;
    }

    esp_err_t err = esp_http_client_set_header(client, "User-Agent",
                                                "esp32-artifact-checker");
    if (err == ESP_OK) {
        err = esp_http_client_set_header(client, "Accept",
                                         "application/vnd.github+json");
    }
    if (err == ESP_OK && include_token && strlen(CONFIG_GITHUB_TOKEN) > 0) {
        char auth_header[160];
        int length = snprintf(auth_header, sizeof(auth_header), "Bearer %s",
                              CONFIG_GITHUB_TOKEN);
        if (length < 0 || (size_t)length >= sizeof(auth_header)) {
            err = ESP_ERR_INVALID_SIZE;
        } else {
            err = esp_http_client_set_header(client, "Authorization", auth_header);
        }
    }
    if (err == ESP_OK && body != NULL) {
        err = esp_http_client_set_header(client, "Content-Type", "application/json");
        if (err == ESP_OK) {
            err = esp_http_client_set_post_field(client, body, (int)strlen(body));
        }
    }
    if (err == ESP_OK) {
        err = esp_http_client_perform(client);
    }

    int status = esp_http_client_get_status_code(client);
    esp_http_client_cleanup(client);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "%s failed: %s", context->operation, esp_err_to_name(err));
        return err;
    }
    if (context->failed) {
        ESP_LOGE(TAG, "%s response could not be processed by the HTTP callback",
                 context->operation);
        return ESP_FAIL;
    }
    if (status != expected_status) {
        ESP_LOGE(TAG, "%s returned HTTP status %d (expected %d)",
                 context->operation,
                 status, expected_status);
        return ESP_FAIL;
    }
    return ESP_OK;
}

static void init_http_context(http_context_t *context, char *response,
                              size_t response_capacity, FILE *download_file)
{
    memset(context, 0, sizeof(*context));
    context->response = response;
    context->response_capacity = response_capacity;
    context->download_file = download_file;
    context->operation = "HTTP request";
    if (response != NULL && response_capacity > 0) {
        response[0] = '\0';
    }
}

static esp_err_t api_get_json(const char *url, char *response,
                              size_t response_capacity,
                              int expected_status, const char *operation,
                              http_context_t *context)
{
    init_http_context(context, response, response_capacity, NULL);
    context->operation = operation;
    return perform_request(HTTP_METHOD_GET, url, NULL, context, true, expected_status);
}

static cJSON *parse_json_response(const char *response)
{
    cJSON *root = cJSON_Parse(response);
    if (root == NULL) {
        ESP_LOGE(TAG, "GitHub API returned invalid JSON");
    }
    return root;
}

static esp_err_t get_latest_artifact(artifact_info_t *artifact,
                                     int64_t *server_epoch)
{
    char url[512];
    char artifact_name[sizeof(CONFIG_STOPS) + 8];
    snprintf(artifact_name, sizeof(artifact_name), "gtfs-%s.db", CONFIG_STOPS);
    snprintf(url, sizeof(url),
             "https://api.github.com/repos/%s/%s/actions/artifacts"
             "?name=gtfs-%s.db&per_page=1",
             CONFIG_GITHUB_OWNER, CONFIG_GITHUB_REPO, CONFIG_STOPS);

    http_context_t context;
    esp_err_t err = api_get_json(url, api_response, sizeof(api_response), 200,
                                 "latest artifact metadata request", &context);
    if (err != ESP_OK) {
        return err;
    }
    if (!parse_http_date(context.server_date, server_epoch)) {
        ESP_LOGE(TAG, "GitHub response did not contain a valid Date header");
        return ESP_ERR_INVALID_RESPONSE;
    }

    cJSON *root = parse_json_response(api_response);
    if (root == NULL) {
        return ESP_ERR_INVALID_RESPONSE;
    }
    cJSON *artifacts = cJSON_GetObjectItem(root, "artifacts");
    cJSON *item = cJSON_IsArray(artifacts) ? cJSON_GetArrayItem(artifacts, 0) : NULL;
    if (item == NULL) {
        cJSON_Delete(root);
        return ESP_ERR_NOT_FOUND;
    }

    cJSON *name = cJSON_GetObjectItem(item, "name");
    cJSON *expired = cJSON_GetObjectItem(item, "expired");
    cJSON *id = cJSON_GetObjectItem(item, "id");
    cJSON *created_at = cJSON_GetObjectItem(item, "created_at");
    cJSON *workflow_run = cJSON_GetObjectItem(item, "workflow_run");
    cJSON *run_id = cJSON_GetObjectItem(workflow_run, "id");
    cJSON *run_created_at = cJSON_GetObjectItem(workflow_run, "created_at");
    const char *timestamp = cJSON_IsString(run_created_at)
                                ? run_created_at->valuestring
                                : (cJSON_IsString(created_at) ? created_at->valuestring : NULL);

    if (cJSON_IsTrue(expired)) {
        cJSON_Delete(root);
        return ESP_ERR_NOT_FOUND;
    }
    if (!cJSON_IsString(name) || strcmp(name->valuestring, artifact_name) != 0 ||
        !cJSON_IsNumber(id) ||
        !parse_iso8601(timestamp, &artifact->workflow_run_epoch)) {
        cJSON_Delete(root);
        return ESP_ERR_INVALID_RESPONSE;
    }

    artifact->artifact_id = (uint64_t)id->valuedouble;
    artifact->workflow_run_id =
        cJSON_IsNumber(run_id) ? (uint64_t)run_id->valuedouble : 0;
    cJSON_Delete(root);
    return ESP_OK;
}

static esp_err_t get_latest_workflow_run(workflow_run_t *run)
{
    char url[384];
    snprintf(url, sizeof(url),
             "https://api.github.com/repos/%s/%s/actions/workflows/db_update.yml/runs"
             "?per_page=1&exclude_pull_requests=true",
             CONFIG_GITHUB_OWNER, CONFIG_GITHUB_REPO);

    http_context_t context;
    esp_err_t err = api_get_json(url, api_response, sizeof(api_response), 200,
                                 "latest workflow run request", &context);
    if (err != ESP_OK) {
        return err;
    }

    cJSON *root = parse_json_response(api_response);
    if (root == NULL) {
        return ESP_ERR_INVALID_RESPONSE;
    }
    cJSON *runs = cJSON_GetObjectItem(root, "workflow_runs");
    cJSON *item = cJSON_IsArray(runs) ? cJSON_GetArrayItem(runs, 0) : NULL;
    if (item == NULL) {
        cJSON_Delete(root);
        return ESP_ERR_NOT_FOUND;
    }

    cJSON *id = cJSON_GetObjectItem(item, "id");
    cJSON *status = cJSON_GetObjectItem(item, "status");
    cJSON *conclusion = cJSON_GetObjectItem(item, "conclusion");
    if (!cJSON_IsNumber(id) || !cJSON_IsString(status)) {
        cJSON_Delete(root);
        return ESP_ERR_INVALID_RESPONSE;
    }

    run->id = (uint64_t)id->valuedouble;
    snprintf(run->status, sizeof(run->status), "%s", status->valuestring);
    snprintf(run->conclusion, sizeof(run->conclusion), "%s",
             cJSON_IsString(conclusion) ? conclusion->valuestring : "");
    cJSON_Delete(root);
    return ESP_OK;
}

static esp_err_t dispatch_workflow(void)
{
    if (strlen(CONFIG_GITHUB_TOKEN) == 0) {
        ESP_LOGE(TAG, "A GitHub token with Actions read/write permission is required "
                      "to dispatch the database workflow");
        return ESP_ERR_NOT_ALLOWED;
    }

    cJSON *root = cJSON_CreateObject();
    cJSON *inputs = cJSON_CreateObject();
    cJSON *inputs_ref = inputs;
    if (root == NULL || inputs == NULL) {
        cJSON_Delete(root);
        cJSON_Delete(inputs);
        return ESP_ERR_NO_MEM;
    }
    bool valid_body = cJSON_AddStringToObject(root, "ref", CONFIG_GITHUB_WORKFLOW_REF) != NULL;
    if (valid_body) {
        valid_body = cJSON_AddItemToObject(root, "inputs", inputs);
        if (valid_body) {
            inputs = NULL;
        }
    }
    if (valid_body) {
        valid_body = cJSON_AddStringToObject(inputs_ref, "url", CONFIG_GTFS_SOURCE_URL) != NULL &&
                     cJSON_AddStringToObject(inputs_ref, "stop-ids", CONFIG_STOPS) != NULL;
    }
    if (!valid_body) {
        cJSON_Delete(root);
        cJSON_Delete(inputs);
        return ESP_ERR_NO_MEM;
    }
    char *body = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    if (body == NULL) {
        return ESP_ERR_NO_MEM;
    }

    char url[384];
    snprintf(url, sizeof(url),
             "https://api.github.com/repos/%s/%s/actions/workflows/"
             "db_update.yml/dispatches",
             CONFIG_GITHUB_OWNER, CONFIG_GITHUB_REPO);
    http_context_t context;
    init_http_context(&context, NULL, 0, NULL);
    context.operation = "workflow dispatch request";
    esp_err_t err = perform_request(HTTP_METHOD_POST, url, body, &context, true, 204);
    cJSON_free(body);
    return err;
}

static esp_err_t wait_for_workflow(uint64_t previous_run_id, workflow_run_t *completed_run)
{
    for (int attempt = 0; attempt < ARTIFACT_POLL_COUNT; ++attempt) {
        if (attempt % 6 == 0) {
            ESP_LOGI(TAG, "Waiting for GitHub workflow completion (check %d/%d)",
                     attempt + 1, ARTIFACT_POLL_COUNT);
        }
        workflow_run_t run = {0};
        esp_err_t err = get_latest_workflow_run(&run);
        if (err == ESP_OK && (previous_run_id == 0 || run.id != previous_run_id)) {
            if (attempt % 6 == 0) {
                ESP_LOGI(TAG, "GitHub workflow %llu status: %s",
                         (unsigned long long)run.id, run.status);
            }
            if (strcmp(run.status, "completed") == 0) {
                if (strcmp(run.conclusion, "success") != 0) {
                    ESP_LOGE(TAG, "Database workflow %llu concluded: %s",
                             (unsigned long long)run.id,
                             run.conclusion[0] ? run.conclusion : "unknown");
                    return ESP_FAIL;
                }
                *completed_run = run;
                ESP_LOGI(TAG, "GitHub database workflow %llu completed successfully",
                         (unsigned long long)run.id);
                return ESP_OK;
            }
        } else if (err != ESP_OK && err != ESP_ERR_NOT_FOUND) {
            return err;
        }
        vTaskDelay(pdMS_TO_TICKS(ARTIFACT_POLL_DELAY_MS));
    }

    ESP_LOGE(TAG, "Timed out waiting for the GitHub database workflow");
    return ESP_ERR_TIMEOUT;
}

static esp_err_t wait_for_run_artifact(uint64_t workflow_run_id,
                                       artifact_info_t *artifact,
                                       int64_t *server_epoch)
{
    for (int attempt = 0; attempt < 30; ++attempt) {
        if (attempt % 6 == 0) {
            ESP_LOGI(TAG, "Waiting for workflow %llu to publish its artifact (check %d/30)",
                     (unsigned long long)workflow_run_id, attempt + 1);
        }
        esp_err_t err = get_latest_artifact(artifact, server_epoch);
        if (err == ESP_OK && artifact->workflow_run_id == workflow_run_id) {
            ESP_LOGI(TAG, "Found the artifact from workflow %llu",
                     (unsigned long long)workflow_run_id);
            return ESP_OK;
        }
        if (err != ESP_OK && err != ESP_ERR_NOT_FOUND) {
            return err;
        }
        vTaskDelay(pdMS_TO_TICKS(ARTIFACT_POLL_DELAY_MS));
    }

    ESP_LOGE(TAG, "Workflow completed without publishing the expected GTFS artifact");
    return ESP_ERR_NOT_FOUND;
}

static esp_err_t download_artifact(uint64_t artifact_id)
{
    char url[384];
    snprintf(url, sizeof(url),
             "https://api.github.com/repos/%s/%s/actions/artifacts/%llu/zip",
             CONFIG_GITHUB_OWNER, CONFIG_GITHUB_REPO,
             (unsigned long long)artifact_id);

    http_context_t context;
    init_http_context(&context, NULL, 0, NULL);
    context.operation = "artifact redirect request";
    esp_err_t err = perform_request(HTTP_METHOD_GET, url, NULL, &context, true, 302);
    if (err != ESP_OK) {
        return err;
    }
    if (context.redirect_location[0] == '\0') {
        ESP_LOGE(TAG, "GitHub artifact response did not include a download URL");
        return ESP_ERR_INVALID_RESPONSE;
    }
    if (strncmp(context.redirect_location, "https://", 8) != 0) {
        ESP_LOGE(TAG, "GitHub artifact redirect was not HTTPS");
        return ESP_ERR_INVALID_RESPONSE;
    }
    char download_url[sizeof(context.redirect_location)];
    snprintf(download_url, sizeof(download_url), "%s", context.redirect_location);

    errno = 0;
    FILE *file = fopen(CANDIDATE_DATABASE_PATH, "wb");
    if (file == NULL) {
        record_storage_full();
        ESP_LOGE(TAG, "Cannot open staged database file: %s", strerror(errno));
        return ESP_FAIL;
    }
    init_http_context(&context, NULL, 0, file);
    context.operation = "artifact database download";
    err = perform_request(HTTP_METHOD_GET, download_url, NULL,
                          &context, false, 200);
    if (err == ESP_OK) {
        long database_size = ftell(file);
        if (database_size >= 0) {
            ESP_LOGI(TAG, "Artifact database download completed (%ld bytes)",
                     database_size);
        }
    }
    errno = 0;
    if (fclose(file) != 0) {
        record_storage_full();
        if (err == ESP_OK) {
            err = ESP_FAIL;
        }
    }
    if (err != ESP_OK) {
        remove(CANDIDATE_DATABASE_PATH);
    }
    return err;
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

static esp_err_t open_read_only_database(const char *path, esp_sqlite3_t **out_db)
{
    esp_sqlite3_config_t config;
    esp_sqlite3_config_init(&config);
    config.path = path;
    config.read_only = true;
    config.create = false;
    config.query_only = true;
    return esp_sqlite3_open(&config, out_db);
}

static esp_err_t validate_database_file(const char *path)
{
    esp_sqlite3_t *candidate = NULL;
    esp_err_t err = open_read_only_database(path, &candidate);
    if (err == ESP_OK) {
        err = esp_sqlite3_close(candidate);
    }
    return err;
}

static esp_err_t replace_database_if_changed(void)
{
    uint8_t candidate_digest[32];
    esp_err_t err = hash_file(CANDIDATE_DATABASE_PATH, candidate_digest);
    if (err != ESP_OK) {
        return err;
    }

    uint8_t current_digest[32];
    if (hash_file(DATABASE_PATH, current_digest) == ESP_OK &&
        memcmp(candidate_digest, current_digest, sizeof(candidate_digest)) == 0) {
        ESP_LOGI(TAG, "Stored SQLite database matches the latest GitHub artifact");
        remove(CANDIDATE_DATABASE_PATH);
        return ESP_OK;
    }

    err = validate_database_file(CANDIDATE_DATABASE_PATH);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Downloaded artifact is not a readable SQLite database");
        return err;
    }

    remove(DATABASE_BACKUP_PATH);
    errno = 0;
    bool had_previous_database = (rename(DATABASE_PATH, DATABASE_BACKUP_PATH) == 0);
    if (!had_previous_database) {
        record_storage_full();
    }
    if (!had_previous_database && errno != ENOENT) {
        ESP_LOGE(TAG, "Cannot preserve the existing database: %s", strerror(errno));
        return ESP_FAIL;
    }
    errno = 0;
    if (rename(CANDIDATE_DATABASE_PATH, DATABASE_PATH) != 0) {
        record_storage_full();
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
    return ESP_OK;
}

static bool database_matches_artifact(uint64_t artifact_id)
{
    FILE *metadata = fopen(DATABASE_METADATA_PATH, "r");
    if (metadata == NULL) {
        return false;
    }

    unsigned long long recorded_artifact_id = 0;
    char recorded_digest[65] = {0};
    bool valid = fscanf(metadata, "%llu %64s", &recorded_artifact_id,
                        recorded_digest) == 2;
    fclose(metadata);
    if (!valid || recorded_artifact_id != artifact_id || strlen(recorded_digest) != 64) {
        return false;
    }

    uint8_t digest[32];
    if (hash_file(DATABASE_PATH, digest) != ESP_OK) {
        return false;
    }
    for (size_t i = 0; i < sizeof(digest); ++i) {
        char pair[3];
        snprintf(pair, sizeof(pair), "%02x", digest[i]);
        if (recorded_digest[i * 2] != pair[0] || recorded_digest[i * 2 + 1] != pair[1]) {
            return false;
        }
    }
    return true;
}

static esp_err_t save_artifact_metadata(uint64_t artifact_id)
{
    uint8_t digest[32];
    esp_err_t err = hash_file(DATABASE_PATH, digest);
    if (err != ESP_OK) {
        return err;
    }

    FILE *metadata = fopen(DATABASE_METADATA_PATH, "w");
    if (metadata == NULL) {
        return ESP_FAIL;
    }
    if (fprintf(metadata, "%llu ", (unsigned long long)artifact_id) < 0) {
        fclose(metadata);
        return ESP_FAIL;
    }
    for (size_t i = 0; i < sizeof(digest); ++i) {
        if (fprintf(metadata, "%02x", digest[i]) < 0) {
            fclose(metadata);
            return ESP_FAIL;
        }
    }
    bool failed = fputc('\n', metadata) == EOF;
    if (fclose(metadata) != 0) {
        failed = true;
    }
    return failed ? ESP_FAIL : ESP_OK;
}

static esp_err_t initialize_storage(void)
{
    if (storage_initialized) {
        return ESP_OK;
    }

    const esp_vfs_fat_mount_config_t config = {
        .max_files = 4,
        .format_if_mount_failed = true,
        .allocation_unit_size = CONFIG_WL_SECTOR_SIZE,
    };
    esp_err_t err = esp_vfs_fat_spiflash_mount_rw_wl(
        "/gtfs", "gtfsdb", &config, &storage_wl_handle);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Failed to mount the wear-levelled FAT database partition: %s",
                 esp_err_to_name(err));
        return err;
    }

    struct stat db_stat;
    if (stat(DATABASE_PATH, &db_stat) != 0 && errno == ENOENT &&
        stat(DATABASE_BACKUP_PATH, &db_stat) == 0 &&
        rename(DATABASE_BACKUP_PATH, DATABASE_PATH) != 0) {
        ESP_LOGE(TAG, "Failed to restore the previous database: %s", strerror(errno));
        return ESP_FAIL;
    }

    err = esp_sqlite3_init();
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Failed to initialize SQLite: %s", esp_err_to_name(err));
        return err;
    }
    storage_initialized = true;
    return ESP_OK;
}

static esp_err_t download_and_install_artifact(uint64_t artifact_id)
{
    ESP_LOGI(TAG, "Downloading GitHub artifact %llu",
             (unsigned long long)artifact_id);
    for (int attempt = 0; attempt < 2; ++attempt) {
        storage_full = false;
        esp_err_t err = download_artifact(artifact_id);
        if (err == ESP_OK) {
            err = replace_database_if_changed();
        }
        if (err == ESP_OK) {
            return save_artifact_metadata(artifact_id);
        }

        remove(CANDIDATE_DATABASE_PATH);
        if (!storage_full || attempt != 0) {
            return err;
        }

        ESP_LOGW(TAG, "FAT partition is full; deleting the stored database and retrying once");
        if (remove(DATABASE_PATH) != 0 && errno != ENOENT) {
            ESP_LOGE(TAG, "Cannot remove the old database to free space: %s",
                     strerror(errno));
            return ESP_FAIL;
        }
        remove(DATABASE_BACKUP_PATH);
        remove(DATABASE_METADATA_PATH);
    }

    return ESP_ERR_NO_MEM;
}

static esp_err_t update_database(void)
{
    ESP_LOGI(TAG, "Starting GitHub artifact check for stops %s", CONFIG_STOPS);
    esp_err_t err = initialize_storage();
    if (err != ESP_OK) {
        return err;
    }

    artifact_info_t artifact = {0};
    int64_t server_epoch = 0;
    err = get_latest_artifact(&artifact, &server_epoch);
    bool needs_refresh = err == ESP_ERR_NOT_FOUND;
    if (needs_refresh) {
        ESP_LOGI(TAG, "No usable GTFS artifact found; requesting a fresh one");
    }
    if (err == ESP_OK) {
        int64_t age_seconds = server_epoch - artifact.workflow_run_epoch;
        needs_refresh = age_seconds > WEEK_SECONDS;
        if (needs_refresh) {
            ESP_LOGI(TAG, "Latest GTFS artifact is older than seven days; refreshing");
        } else {
            ESP_LOGI(TAG, "Latest GTFS artifact is less than seven days old");
        }
    } else if (err != ESP_ERR_NOT_FOUND) {
        return err;
    }

    if (needs_refresh) {
        workflow_run_t previous_run = {0};
        uint64_t previous_run_id = 0;
        esp_err_t run_err = get_latest_workflow_run(&previous_run);
        if (run_err == ESP_OK) {
            previous_run_id = previous_run.id;
        } else if (run_err != ESP_ERR_NOT_FOUND) {
            return run_err;
        }
        ESP_LOGI(TAG, "Dispatching the GitHub database workflow");
        err = dispatch_workflow();
        if (err != ESP_OK) {
            return err;
        }
        ESP_LOGI(TAG, "GitHub accepted the workflow dispatch");
        workflow_run_t completed_run = {0};
        err = wait_for_workflow(previous_run_id, &completed_run);
        if (err != ESP_OK) {
            return err;
        }
        err = wait_for_run_artifact(completed_run.id, &artifact, &server_epoch);
        if (err != ESP_OK) {
            return err;
        }
    }

    struct stat db_stat;
    if (stat(DATABASE_PATH, &db_stat) == 0) {
        if (!needs_refresh && database_matches_artifact(artifact.artifact_id)) {
            ESP_LOGI(TAG, "Stored SQLite database matches the latest GitHub artifact");
            return ESP_OK;
        }
    } else if (errno != ENOENT) {
        ESP_LOGE(TAG, "Cannot inspect the stored database: %s", strerror(errno));
        return ESP_FAIL;
    }

    return download_and_install_artifact(artifact.artifact_id);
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
    esp_err_t err = initialize_storage();
    if (err != ESP_OK) {
        return err;
    }
    return open_read_only_database(DATABASE_PATH, out_db);
}
