# SEQ Public Transport Departure Board

ESP32-S3 departure board firmware that refreshes its GTFS SQLite database from
a GitHub Actions artifact and stores it on wear-levelled FAT flash.

## Database update setup

- The source feed defaults to `https://gtfsrt.api.translink.com.au/GTFS/SEQ_GTFS.zip`.
- Configure details in project menuconfig.
- The SQLite database is available at `/gtfs/gtfs.db`. open:
  `schedule_db_manager_open_database()` close: `esp_sqlite3_close()`.
- If an update runs out of FAT space, the firmware removes the old database and
  retries the download and install once.

The checked-in `partitions.csv` reserves the remaining 13.9 MiB of a 16 MiB
flash device for the `gtfsdb` FAT partition. It has a single factory app
partition and no OTA slots. Fast seek is enabled for FAT.

## Screen Details
- 3.5 inch tft panel
- 320 by 480
- uses st7796S driver chip
- https://www.aliexpress.com/item/1005012065431651.html?spm=a2g0o.order_list.order_list_main.15.40cc1802sA5cra