#include <stdio.h>
#include <stdint.h>
#include <string.h>
#include <stdlib.h>
#include <inttypes.h>
#include <time.h>
#include <sys/time.h>

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "freertos/event_groups.h"
#include "driver/gpio.h"
#include "esp_system.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "esp_sntp.h"
#include "esp_rom_sys.h"
#include "nvs_flash.h"
#include "nvs.h"
#include "mqtt_client.h"
#include "cJSON.h"

static const char *TAG = "M1_MQTT_B";

/* =========================================================================
- [THAY ĐỔI] 1. THAM SỐ CẤU HÌNH THEO NHÓM & LƯỢT ĐO
- ========================================================================= */
#define WIFI_SSID               "EE4266-g02"               // Khớp SSID Hotspot trên Gateway
#define WIFI_PASS               "12345678"                 // Khớp mật khẩu Hotspot trên Gateway
#define MQTT_BROKER_URI         "mqtt://192.168.100.2:1883" // IP Server trên mạng Ethernet nội bộ
#define GROUP_ID                "g02"                      // Mã nhóm g02
#define DEV_ID                  "esp32-1"                  // [THAY ĐỔI] Tên thiết bị <dev>
#define SENSOR_NAME             "temp"                     // [THAY ĐỔI] Tên cảm biến/mẫu <tên> theo quy ước mục 5.2
#define RUN_ID_DEFAULT          "M1-B-Q1-r1"               // Giá trị khởi tạo mặc định nếu chưa lưu trong NVS

// [THAY ĐỔI] Cấu hình cảm biến DHT22 trên chân D27 (GPIO27)
#define DHT22_GPIO              GPIO_NUM_27                // Chân D27 -> GPIO27

// [THAY ĐỔI] Cấu hình Luồng B (F3, Mục 6.5 & demo LWT)
#define MQTT_QOS_DEFAULT        1                          // Giá trị mặc định: 0, 1 hoặc 2 (B-Q0 / B-Q1 / B-Q2)
#define MQTT_KEEPALIVE_SEC      30                         // [THAY ĐỔI] Tham chiếu 30s; khi demo LWT có thể đổi thành 10s
#define MQTT_CLEAN_SESSION      0                          // Tham chiếu mục 6.5: Clean Session = 0

// [THAY ĐỔI] Cấu hình SNTP & nhịp sinh mẫu (F1, F2)
#define SNTP_SERVER_IP          "10.42.0.1"                // IP Gateway phát nguồn chrony/SNTP
#define SAMPLE_PERIOD_MS        2000                       // DHT22 ổn định hơn ở >= 2000ms (có thể chỉnh nếu cần)
#define SEND_QUEUE_LEN          64                         // Độ dài hàng đợi FreeRTOS giữa task sinh và task gửi

/* =========================================================================
- 2. CẤU TRÚC DỮ LIỆU, TRẠNG THÁI ĐỘNG & BỘ ĐẾM NGUỒN
- ========================================================================= */
typedef struct {
    char run[32];
    char dev[16];
    uint32_t boot;
    uint32_t seq;
    int64_t ts_ms;
    float value;
    int qos;
    int64_t t_gen_us;
    int64_t t_send_start_us;
    int64_t t_done_us;
} telemetry_item_t;

typedef struct {
    uint32_t generated;
    uint32_t enqueued;
    uint32_t dropped_src;
    uint32_t send_ok;
    uint32_t send_fail;
    uint32_t max_queue;
} source_stats_t;

static QueueHandle_t s_send_queue = NULL;
static TaskHandle_t s_sampler_task_handle = NULL;
static esp_mqtt_client_handle_t s_mqtt_client = NULL;
static EventGroupHandle_t s_net_events = NULL;
static source_stats_t s_stats = {0};
static uint32_t s_boot_count = 0;
static uint32_t s_seq_counter = 0;

static portMUX_TYPE s_cfg_mux = portMUX_INITIALIZER_UNLOCKED;
static char s_run_id[32] = RUN_ID_DEFAULT;
static int s_qos_level = MQTT_QOS_DEFAULT;

static char s_topic_sensor[96];
static char s_topic_status[96];
static char s_topic_cmd_cfg[96];
static char s_topic_cmd_ack[96];
static bool s_mqtt_connected = false;
static float s_last_valid_temp = 25.0f;
static portMUX_TYPE s_dht_mux = portMUX_INITIALIZER_UNLOCKED;

#define WIFI_CONNECTED_BIT BIT0

/* =========================================================================
- 3. DRIVER ĐỌC CẢM BIẾN DHT22 (GPIO27)
- ========================================================================= */
static int dht22_wait_level(gpio_num_t pin, int level, int timeout_us) {
    int elapsed = 0;
    while (gpio_get_level(pin) != level) {
        if (elapsed >= timeout_us) {
            return -1;
        }
        esp_rom_delay_us(1);
        elapsed++;
    }
    return elapsed;
}

static esp_err_t dht22_read_temperature(gpio_num_t pin, float *out_temp_c, float *out_humi) {
    uint8_t data[5] = {0};

    gpio_set_direction(pin, GPIO_MODE_OUTPUT_OD);
    gpio_set_level(pin, 0);
    esp_rom_delay_us(1500);
    gpio_set_level(pin, 1);
    esp_rom_delay_us(30);
    gpio_set_direction(pin, GPIO_MODE_INPUT);

    portENTER_CRITICAL(&s_dht_mux);

    if (dht22_wait_level(pin, 0, 100) < 0) {
        portEXIT_CRITICAL(&s_dht_mux);
        return ESP_ERR_TIMEOUT;
    }
    if (dht22_wait_level(pin, 1, 120) < 0) {
        portEXIT_CRITICAL(&s_dht_mux);
        return ESP_ERR_TIMEOUT;
    }
    if (dht22_wait_level(pin, 0, 120) < 0) {
        portEXIT_CRITICAL(&s_dht_mux);
        return ESP_ERR_TIMEOUT;
    }

    for (int i = 0; i < 40; i++) {
        if (dht22_wait_level(pin, 1, 100) < 0) {
            portEXIT_CRITICAL(&s_dht_mux);
            return ESP_ERR_TIMEOUT;
        }
        int high_us = dht22_wait_level(pin, 0, 120);
        if (high_us < 0) {
            portEXIT_CRITICAL(&s_dht_mux);
            return ESP_ERR_TIMEOUT;
        }

        data[i / 8] <<= 1;
        if (high_us > 45) {
            data[i / 8] |= 0x01;
        }
    }

    portEXIT_CRITICAL(&s_dht_mux);

    uint8_t checksum = (uint8_t)((data[0] + data[1] + data[2] + data[3]) & 0xFF);
    if (data[4] != checksum) {
        return ESP_ERR_INVALID_CRC;
    }

    uint16_t raw_humi = ((uint16_t)data[0] << 8) | data[1];
    uint16_t raw_temp = ((uint16_t)data[2] << 8) | data[3];

    if (out_humi) {
        *out_humi = (float)raw_humi / 10.0f;
    }
    if (out_temp_c) {
        float temp = (float)(raw_temp & 0x7FFF) / 10.0f;
        if (raw_temp & 0x8000) {
            temp = -temp;
        }
        *out_temp_c = temp;
    }

    return ESP_OK;
}

/* =========================================================================
- 4. NVS LƯU BỘ ĐẾM BOOT & CẤU HÌNH ĐỘNG (run, qos)
- ========================================================================= */
static uint32_t load_and_increment_boot_count(void) {
    nvs_handle_t handle;
    uint32_t boot = 0;
    if (nvs_open("m1_state", NVS_READWRITE, &handle) == ESP_OK) {
        nvs_get_u32(handle, "boot_cnt", &boot);
        boot++;
        nvs_set_u32(handle, "boot_cnt", boot);
        nvs_commit(handle);
        nvs_close(handle);
    } else {
        boot = 1;
    }
    return boot;
}

static void save_runtime_cfg_to_nvs(const char *run_id, int qos) {
    nvs_handle_t handle;
    if (nvs_open("m1_cfg", NVS_READWRITE, &handle) == ESP_OK) {
        if (run_id != NULL && run_id[0] != '\0') {
            nvs_set_str(handle, "run_id", run_id);
        }
        nvs_set_i32(handle, "qos_lvl", (int32_t)qos);
        nvs_commit(handle);
        nvs_close(handle);
    }
}

static void load_runtime_cfg_from_nvs(void) {
    nvs_handle_t handle;
    portENTER_CRITICAL(&s_cfg_mux);
    snprintf(s_run_id, sizeof(s_run_id), "%s", RUN_ID_DEFAULT);
    s_qos_level = MQTT_QOS_DEFAULT;
    portEXIT_CRITICAL(&s_cfg_mux);

    if (nvs_open("m1_cfg", NVS_READONLY, &handle) == ESP_OK) {
        char buf[32] = {0};
        size_t len = sizeof(buf);
        int32_t qos_val = MQTT_QOS_DEFAULT;

        esp_err_t err_run = nvs_get_str(handle, "run_id", buf, &len);
        esp_err_t err_qos = nvs_get_i32(handle, "qos_lvl", &qos_val);

        portENTER_CRITICAL(&s_cfg_mux);
        if (err_run == ESP_OK && buf[0] != '\0') {
            snprintf(s_run_id, sizeof(s_run_id), "%s", buf);
        }
        if (err_qos == ESP_OK && qos_val >= 0 && qos_val <= 2) {
            s_qos_level = (int)qos_val;
        }
        portEXIT_CRITICAL(&s_cfg_mux);

        nvs_close(handle);
    }
}

static void get_runtime_cfg_snapshot(char *out_run, size_t out_run_len, int *out_qos) {
    portENTER_CRITICAL(&s_cfg_mux);
    if (out_run && out_run_len > 0) {
        snprintf(out_run, out_run_len, "%s", s_run_id);
    }
    if (out_qos) {
        *out_qos = s_qos_level;
    }
    portEXIT_CRITICAL(&s_cfg_mux);
}

static void apply_runtime_cfg(const char *new_run, bool has_new_run, int new_qos, bool has_new_qos) {
    char snap_run[32] = {0};
    int snap_qos = 0;

    portENTER_CRITICAL(&s_cfg_mux);
    if (has_new_run && new_run != NULL && new_run[0] != '\0') {
        snprintf(s_run_id, sizeof(s_run_id), "%s", new_run);
    }
    if (has_new_qos && new_qos >= 0 && new_qos <= 2) {
        s_qos_level = new_qos;
    }
    snprintf(snap_run, sizeof(snap_run), "%s", s_run_id);
    snap_qos = s_qos_level;
    portEXIT_CRITICAL(&s_cfg_mux);

    save_runtime_cfg_to_nvs(snap_run, snap_qos);
    ESP_LOGI(TAG, "CFG UPDATED -> run='%s', qos=%d (saved to NVS)", snap_run, snap_qos);

    if (s_mqtt_connected && s_mqtt_client != NULL) {
        char ack_msg[128];
        snprintf(ack_msg, sizeof(ack_msg),
                 "{\"dev\":\"%s\",\"boot\":%" PRIu32 ",\"run\":\"%s\",\"qos\":%d}",
                 DEV_ID, s_boot_count, snap_run, snap_qos);
        esp_mqtt_client_publish(s_mqtt_client, s_topic_cmd_ack, ack_msg, 0, 1, 0);
    }
}

static void handle_cmd_cfg_payload(const char *data, int data_len) {
    if (data == NULL || data_len <= 0) {
        return;
    }

    char *buf = malloc((size_t)data_len + 1);
    if (buf == NULL) {
        return;
    }
    memcpy(buf, data, (size_t)data_len);
    buf[data_len] = '\0';

    bool has_run = false;
    bool has_qos = false;
    char parsed_run[32] = {0};
    int parsed_qos = 0;

    cJSON *json = cJSON_Parse(buf);
    if (json != NULL) {
        cJSON *j_run = cJSON_GetObjectItemCaseSensitive(json, "run");
        if (cJSON_IsString(j_run) && j_run->valuestring != NULL && j_run->valuestring[0] != '\0') {
            snprintf(parsed_run, sizeof(parsed_run), "%s", j_run->valuestring);
            has_run = true;
        }

        cJSON *j_qos = cJSON_GetObjectItemCaseSensitive(json, "qos");
        if (cJSON_IsNumber(j_qos)) {
            int q = j_qos->valueint;
            if (q >= 0 && q <= 2) {
                parsed_qos = q;
                has_qos = true;
            }
        }
        cJSON_Delete(json);
    } else {
        // Hỗ trợ chuỗi ngắn gọn dạng: "run=E2_l10_r1_B-Q2,qos=2" hoặc "qos=1"
        char *p_run = strstr(buf, "run=");
        if (p_run != NULL) {
            p_run += 4;
            size_t i = 0;
            while (p_run[i] != '\0' && p_run[i] != ',' && p_run[i] != ' ' && i < sizeof(parsed_run) - 1) {
                parsed_run[i] = p_run[i];
                i++;
            }
            parsed_run[i] = '\0';
            if (i > 0) {
                has_run = true;
            }
        }

        char *p_qos = strstr(buf, "qos=");
        if (p_qos != NULL) {
            int q = atoi(p_qos + 4);
            if (q >= 0 && q <= 2) {
                parsed_qos = q;
                has_qos = true;
            }
        }
    }

    if (has_run || has_qos) {
        apply_runtime_cfg(parsed_run, has_run, parsed_qos, has_qos);
    } else {
        ESP_LOGW(TAG, "Bo qua lenh cfg khong hop le: %s", buf);
    }

    free(buf);
}

static int64_t now_epoch_ms(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return ((int64_t)tv.tv_sec * 1000LL) + ((int64_t)tv.tv_usec / 1000LL);
}

/* =========================================================================
- 5. ĐỒNG BỘ SNTP LÚC KHỞI ĐỘNG (F1: không tự đồng bộ lại giữa chừng)
- ========================================================================= */
static void sync_time_once_at_boot(void) {
    ESP_LOGI(TAG, "Dong bo SNTP tu %s...", SNTP_SERVER_IP);
    esp_sntp_setoperatingmode(SNTP_OPMODE_POLL);
    esp_sntp_setservername(0, SNTP_SERVER_IP);
    esp_sntp_set_sync_mode(SNTP_SYNC_MODE_IMMED);
    esp_sntp_init();

    int retry = 0;
    while (sntp_get_sync_status() == SNTP_SYNC_STATUS_RESET && retry < 20) {
        vTaskDelay(pdMS_TO_TICKS(500));
        retry++;
    }

    esp_sntp_stop();

    time_t now = 0;
    struct tm timeinfo = {0};
    time(&now);
    localtime_r(&now, &timeinfo);
    ESP_LOGI(TAG, "Thoi gian hien tai: %s", asctime(&timeinfo));
}

/* =========================================================================
- 6. WI-FI & MQTT EVENT HANDLER (Luồng B, LWT, status retained, cmd/cfg)
- ========================================================================= */
static void wifi_event_handler(void *arg, esp_event_base_t event_base,
                               int32_t event_id, void *event_data) {
    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
        esp_wifi_connect();
    } else if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_DISCONNECTED) {
        s_mqtt_connected = false;
        xEventGroupClearBits(s_net_events, WIFI_CONNECTED_BIT);
        ESP_LOGW(TAG, "Mat ket noi Wi-Fi, dang ket noi lai...");
        esp_wifi_connect();
    } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
        ip_event_got_ip_t *event = (ip_event_got_ip_t *)event_data;
        ESP_LOGI(TAG, "ESP32 da nhan IP: " IPSTR, IP2STR(&event->ip_info.ip));
        xEventGroupSetBits(s_net_events, WIFI_CONNECTED_BIT);
    }
}

static void mqtt_event_handler(void *handler_args, esp_event_base_t base,
                               int32_t event_id, void *event_data) {
    esp_mqtt_event_handle_t event = (esp_mqtt_event_handle_t)event_data;

    switch ((esp_mqtt_event_id_t)event_id) {
        case MQTT_EVENT_CONNECTED: {
            s_mqtt_connected = true;
            char cur_run[32] = {0};
            int cur_qos = 0;
            get_runtime_cfg_snapshot(cur_run, sizeof(cur_run), &cur_qos);

            ESP_LOGI(TAG, "Da ket noi MQTT Broker (run='%s', qos=%d, KeepAlive=%ds)",
                     cur_run, cur_qos, MQTT_KEEPALIVE_SEC);

            // Publish "online" dạng retained lên topic status
            esp_mqtt_client_publish(s_mqtt_client, s_topic_status, "online", 6, 1, 1);

            // Đăng ký topic nhận cấu hình động qos & run
            esp_mqtt_client_subscribe(s_mqtt_client, s_topic_cmd_cfg, 1);
            break;
        }

        case MQTT_EVENT_DISCONNECTED:
            s_mqtt_connected = false;
            ESP_LOGW(TAG, "Mat ket noi MQTT Broker");
            break;

        case MQTT_EVENT_DATA:
            if (event->topic != NULL && event->topic_len > 0 &&
                strncmp(event->topic, s_topic_cmd_cfg, (size_t)event->topic_len) == 0 &&
                strlen(s_topic_cmd_cfg) == (size_t)event->topic_len) {
                handle_cmd_cfg_payload(event->data, event->data_len);
            }
            break;

        case MQTT_EVENT_ERROR:
            s_stats.send_fail++;
            ESP_LOGE(TAG, "MQTT_EVENT_ERROR");
            break;

        default:
            break;
    }
}

static void wifi_init_sta(void) {
    s_net_events = xEventGroupCreate();
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    esp_netif_create_default_wifi_sta();

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));

    ESP_ERROR_CHECK(esp_event_handler_register(WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL));
    ESP_ERROR_CHECK(esp_event_handler_register(IP_EVENT, IP_EVENT_STA_GOT_IP, &wifi_event_handler, NULL));

    wifi_config_t wifi_config = {0};
    snprintf((char *)wifi_config.sta.ssid, sizeof(wifi_config.sta.ssid), "%s", WIFI_SSID);
    snprintf((char *)wifi_config.sta.password, sizeof(wifi_config.sta.password), "%s", WIFI_PASS);
    wifi_config.sta.threshold.authmode = WIFI_AUTH_WPA2_PSK;

    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
    ESP_ERROR_CHECK(esp_wifi_start());

    xEventGroupWaitBits(s_net_events, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);
}

static void mqtt_app_start(void) {
    snprintf(s_topic_sensor, sizeof(s_topic_sensor),
             "ee4266/%s/%s/sensor/%s", GROUP_ID, DEV_ID, SENSOR_NAME);
    snprintf(s_topic_status, sizeof(s_topic_status),
             "ee4266/%s/%s/status", GROUP_ID, DEV_ID);
    snprintf(s_topic_cmd_cfg, sizeof(s_topic_cmd_cfg),
             "ee4266/%s/%s/cmd/cfg", GROUP_ID, DEV_ID);
    snprintf(s_topic_cmd_ack, sizeof(s_topic_cmd_ack),
             "ee4266/%s/%s/cmd/ack", GROUP_ID, DEV_ID);

    char client_id[64];
    snprintf(client_id, sizeof(client_id), "%s-%s-client", GROUP_ID, DEV_ID);

    esp_mqtt_client_config_t mqtt_cfg = {
        .broker.address.uri = MQTT_BROKER_URI,
        .credentials.client_id = client_id,
        .session.disable_clean_session = (MQTT_CLEAN_SESSION == 0),
        .session.keepalive = MQTT_KEEPALIVE_SEC,
        .session.last_will.topic = s_topic_status,
        .session.last_will.msg = "offline",
        .session.last_will.msg_len = 7,
        .session.last_will.qos = 1,
        .session.last_will.retain = 1,
    };

    s_mqtt_client = esp_mqtt_client_init(&mqtt_cfg);
    ESP_ERROR_CHECK(esp_mqtt_client_register_event(s_mqtt_client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL));
    ESP_ERROR_CHECK(esp_mqtt_client_start(s_mqtt_client));
}

/* =========================================================================
- 7. TASK ĐỌC DHT22 (Timer chu kỳ) & TASK GỬI (Queue)
- ========================================================================= */
static void sample_timer_cb(void *arg) {
    if (s_sampler_task_handle != NULL) {
        xTaskNotifyGive(s_sampler_task_handle);
    }
}

static void dht22_sampler_task(void *pvParameters) {
    gpio_set_pull_mode(DHT22_GPIO, GPIO_PULLUP_ONLY);

    while (1) {
        ulTaskNotifyTake(pdTRUE, portMAX_DELAY);

        char cur_run[32] = {0};
        int cur_qos = 0;
        get_runtime_cfg_snapshot(cur_run, sizeof(cur_run), &cur_qos);

        telemetry_item_t item = {0};
        s_stats.generated++;
        s_seq_counter++;

        float temp_c = 0.0f;
        float humi = 0.0f;
        esp_err_t err = dht22_read_temperature(DHT22_GPIO, &temp_c, &humi);
        if (err == ESP_OK) {
            s_last_valid_temp = temp_c;
        } else {
            ESP_LOGW(TAG, "DHT22 (GPIO27) doc loi: %s, dung gia tri gan nhat %.1f C",
                     esp_err_to_name(err), s_last_valid_temp);
            temp_c = s_last_valid_temp;
        }

        snprintf(item.run, sizeof(item.run), "%s", cur_run);
        snprintf(item.dev, sizeof(item.dev), "%s", DEV_ID);
        item.boot = s_boot_count;
        item.seq = s_seq_counter;
        item.ts_ms = now_epoch_ms();
        item.value = temp_c;
        item.qos = cur_qos;
        item.t_gen_us = esp_timer_get_time();

        if (xQueueSend(s_send_queue, &item, 0) == pdTRUE) {
            s_stats.enqueued++;
            UBaseType_t cur_len = uxQueueMessagesWaiting(s_send_queue);
            if (cur_len > s_stats.max_queue) {
                s_stats.max_queue = (uint32_t)cur_len;
            }
        } else {
            s_stats.dropped_src++;
        }
    }
}

static void mqtt_sender_task(void *pvParameters) {
    telemetry_item_t item;
    while (1) {
        if (xQueueReceive(s_send_queue, &item, portMAX_DELAY) == pdTRUE) {
            item.t_send_start_us = esp_timer_get_time();

            cJSON *root = cJSON_CreateObject();
            cJSON_AddStringToObject(root, "run", item.run);
            cJSON_AddStringToObject(root, "dev", item.dev);
            cJSON_AddNumberToObject(root, "boot", (double)item.boot);
            cJSON_AddNumberToObject(root, "seq", (double)item.seq);
            cJSON_AddNumberToObject(root, "ts", (double)item.ts_ms);
            cJSON_AddNumberToObject(root, "v", item.value);

            char *payload_str = cJSON_PrintUnformatted(root);
            int msg_id = -1;

            if (s_mqtt_connected && payload_str != NULL) {
                msg_id = esp_mqtt_client_publish(
                    s_mqtt_client,
                    s_topic_sensor,
                    payload_str,
                    0,
                    item.qos,
                    0
                );
            }

            item.t_done_us = esp_timer_get_time();

            if (msg_id >= 0) {
                s_stats.send_ok++;
                ESP_LOGI(TAG, "SENT seq=%" PRIu32 " qos=%d run=%s t_gen=%" PRId64 " t_start=%" PRId64 " t_done=%" PRId64 " | %s",
                         item.seq, item.qos, item.run, item.t_gen_us, item.t_send_start_us, item.t_done_us,
                         payload_str ? payload_str : "");
            } else {
                s_stats.send_fail++;
                ESP_LOGW(TAG, "SEND_FAIL seq=%" PRIu32 " qos=%d run=%s (connected=%d)",
                         item.seq, item.qos, item.run, s_mqtt_connected);
            }

            if (payload_str) {
                cJSON_free(payload_str);
            }
            cJSON_Delete(root);
        }
    }
}

static void stats_monitor_task(void *pvParameters) {
    while (1) {
        vTaskDelay(pdMS_TO_TICKS(10000));
        char cur_run[32] = {0};
        int cur_qos = 0;
        get_runtime_cfg_snapshot(cur_run, sizeof(cur_run), &cur_qos);

        ESP_LOGI(TAG, "STATS [run=%s, qos=%d, boot=%" PRIu32 "] gen=%" PRIu32 " enq=%" PRIu32
                 " drop_src=%" PRIu32 " ok=%" PRIu32 " fail=%" PRIu32 " max_q=%" PRIu32,
                 cur_run, cur_qos, s_boot_count, s_stats.generated, s_stats.enqueued,
                 s_stats.dropped_src, s_stats.send_ok, s_stats.send_fail, s_stats.max_queue);
    }
}

void app_main(void) {
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ESP_ERROR_CHECK(nvs_flash_init());
    }

    s_boot_count = load_and_increment_boot_count();
    load_runtime_cfg_from_nvs();
    s_send_queue = xQueueCreate(SEND_QUEUE_LEN, sizeof(telemetry_item_t));

    wifi_init_sta();
    sync_time_once_at_boot();
    mqtt_app_start();

    xTaskCreate(dht22_sampler_task, "dht22_sampler", 4096, NULL, 6, &s_sampler_task_handle);
    xTaskCreate(mqtt_sender_task, "mqtt_sender", 4096, NULL, 5, NULL);
    xTaskCreate(stats_monitor_task, "stats_mon", 3072, NULL, 3, NULL);

    esp_timer_create_args_t timer_args = {
        .callback = &sample_timer_cb,
        .name = "sample_timer"
    };
    esp_timer_handle_t sample_timer = NULL;
    ESP_ERROR_CHECK(esp_timer_create(&timer_args, &sample_timer));
    ESP_ERROR_CHECK(esp_timer_start_periodic(sample_timer, (uint64_t)SAMPLE_PERIOD_MS * 1000ULL));
}