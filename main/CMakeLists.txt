#[[idf_component_register(SRCS "schedule_db_manager.c" "main.c" "wifi_manager.c"
                    INCLUDE_DIRS "."
                    REQUIRES esp_http_client esp_rom mbedtls
                             esp_sqlite3 fatfs wear_levelling
                             esp_wifi)]]
idf_component_register(SRCS "schedule_db_manager.c" "main.c" "wifi_manager.c"
                    INCLUDE_DIRS ".")
