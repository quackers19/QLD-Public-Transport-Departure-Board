#include <stdio.h>
#include <stdbool.h>
#include "esp_log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

#include <pb_encode.h>
#include "gtfs-realtime.pb.h"
#include "wifi_manager.h"
#include "schedule_db_manager.h"


static const char *TAG = "main";

void app_main(void)
{
    wifi_init();
    while (!wifi_is_connected()) {
        wifi_check_connection_manual();
        vTaskDelay(pdMS_TO_TICKS(1000));
    }

    // Init storage
    esp_err_t err = initialize_storage();
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "Storage initialization failed: %s", esp_err_to_name(err));
        ESP_LOGE(TAG, "Application cannot continue without storage");

        vTaskSuspend(NULL);
    }


    while (true) {
        BaseType_t task_created = xTaskCreate(
            check_github_artifact_task, "check_gh_artifact", 16384, NULL, 5, NULL);
        if (task_created != pdPASS) {
            ESP_LOGE(TAG, "Failed to create GitHub artifact check task");
        }
        //24 hrs in num of ticks
        vTaskDelay(86400000);
    }
}
