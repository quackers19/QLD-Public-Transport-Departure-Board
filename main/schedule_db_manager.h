#ifndef SCHEDULE_DB_MANAGER_H
#define SCHEDULE_DB_MANAGER_H

#include "esp_sqlite3.h"

void check_github_artifact_task(void *pvParameters);
esp_err_t schedule_db_manager_open_database(esp_sqlite3_t **out_db);
esp_err_t initialize_storage(void);

#endif