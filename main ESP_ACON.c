#include <stdio.h>
#include <stdint.h>
#include <stdbool.h>
#include <math.h>
#include <string.h>
#include <strings.h>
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
#include "lwip/inet.h"
#include "lwip/sockets.h"
#include "coap3/coap.h"
#include "cJSON.h"

static const char *TAG = "M2_COAP_AC";

/* =========================================================================
- 1. THAM SỐ CẤU HÌNH HỆ THỐNG & THÍ NGHIỆM (RÀ SOÁT KỸ MỤC NÀY)
- ========================================================================= */

// [SỬA NẾU CẦN] Đổi đúng SSID và mật khẩu Wi-Fi hotspot phát trên PC Gateway
#define WIFI_SSID               "EE4266-g02"
#define WIFI_PASS               "12345678"

// [KIỂM TRA] Theo sơ đồ địa chỉ mục 3.2: Gateway trên đoạn hotspot là 10.42.0.1
#define GATEWAY_IP              "10.42.0.1"

// [SỬA NẾU CẦN] Tên thiết bị <dev> (ví dụ "esp32-1" hoặc "esp32-2" nếu dùng 2 board)
#define DEV_ID                  "esp32-2"

// Mã lượt chạy cố định cho firmware A-CON; đổi tại đây khi chạy lượt mới.
#define RUN_ID_DEFAULT          "E1-A-CON-r1"

// [KIỂM TRA] Chân phần cứng theo mạch của bạn: DHT22 ở GPIO 27, LED ở GPIO 25
#define DHT22_GPIO              GPIO_NUM_27
#define LED_GPIO                GPIO_NUM_25

// [SỬA NẾU CẦN] Đặt 1 nếu mạch LED bật khi mức cao (GPIO -> LED -> điện trở -> GND),
// hoặc đổi thành 0 nếu mạch active-low (3V3 -> LED -> điện trở -> GPIO)
#define LED_ACTIVE_LEVEL        1

typedef enum {
    COAP_MODE_CON = 0,
    COAP_MODE_NON = 1
} coap_a_mode_t;

// Firmware này cố định ở A-CON; không hỗ trợ chuyển mode khi đang chạy.
#define COAP_MODE_DEFAULT       COAP_MODE_CON

// [KIỂM TRA] Mục 6.3 quy định sinh 200 mẫu ở 1 mẫu/s (1000 ms).
// DHT22 được đọc vật lý tối thiểu mỗi 2000 ms; các nhịp 1000 ms xen giữa lấy giá trị hợp lệ gần nhất.
#define SAMPLE_PERIOD_MS        1000
#define DHT22_MIN_INTERVAL_US   2000000LL

// [SỬA NẾU CẦN] Kích thước hàng đợi mẫu giữa task sinh mẫu và task gửi CoAP
#define SEND_QUEUE_LEN          64

// [KIỂM TRA] Mục 5.3 / F6: ghi nhớ 32 cmd_id gần nhất để phát hiện lệnh trùng (duplicate)
#define CMD_HISTORY_LEN         32

// [KIỂM TRA] Tham số RFC 7252 mặc định theo Mục 6.5: ACK_TIMEOUT=2s, MAX_RETRANSMIT=4
// Tổng thời gian chờ tối đa khi truyền lại 4 lần (~2 + 4 + 8 + 16s) + biên an toàn
#define COAP_CON_WAIT_US        32000000LL

#define WIFI_CONNECTED_BIT      BIT0

/* =========================================================================
- 2. CẤU TRÚC DỮ LIỆU, BỘ ĐẾM NGUỒN & TRẠNG THÁI RUNTIME
- ========================================================================= */
typedef struct {
    char run[48];
    char dev[24];
    uint32_t boot;
    uint32_t seq;
    int64_t ts_ms;
    float value;
    coap_a_mode_t mode;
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

typedef struct {
    char cmd_id[40];
    char status[16];
    int ver;
    int requested_led;
    int led;
    int64_t ts_ms;
    int64_t ttl_ms;
    int64_t t_applied_ms;
    bool valid;
} cmd_record_t;

static QueueHandle_t s_send_queue = NULL;
static TaskHandle_t s_sampler_task_handle = NULL;
static EventGroupHandle_t s_net_events = NULL;

/* Remote run control: STOP pauses new sampling and drains queued telemetry. */
static bool s_run_enabled = true;
static bool s_sampler_busy = false;
static bool s_sender_busy = false;

static source_stats_t s_stats = {0};
static uint32_t s_boot_count = 0;
static uint32_t s_seq_counter = 0;

static portMUX_TYPE s_cfg_mux = portMUX_INITIALIZER_UNLOCKED;
static char s_run_id[48] = RUN_ID_DEFAULT;
static coap_a_mode_t s_coap_mode = COAP_MODE_CON;

// [SỬA NẾU CẦN] Giá trị nhiệt độ dự phòng ban đầu nếu 2 giây đầu đọc DHT22 chưa thành công
static float s_last_valid_temp = 25.0f;
static bool s_has_valid_temp = false;
static int64_t s_last_dht_read_us = -3000000LL;
static portMUX_TYPE s_dht_mux = portMUX_INITIALIZER_UNLOCKED;

/* Trạng thái thực thi lệnh Luồng C (PUT /actuator/led) */
static int s_last_applied_ver = -1;
static int s_current_led_state = 0;
static cmd_record_t s_cmd_hist[CMD_HISTORY_LEN] = {0};
static int s_cmd_hist_idx = 0;
static bool s_epoch_time_valid = false;

/* Trạng thái giao dịch CoAP client POST /telemetry (Luồng A) */
static volatile bool s_tx_done = false;
static volatile bool s_tx_got_204 = false;
static volatile bool s_tx_sent_ok = false;

static int64_t now_epoch_ms(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return ((int64_t)tv.tv_sec * 1000LL) + ((int64_t)tv.tv_usec / 1000LL);
}

static void write_led_hardware(int logical_led_state) {
    int normalized = logical_led_state ? 1 : 0;
    int pin_level = normalized ? LED_ACTIVE_LEVEL : (1 - LED_ACTIVE_LEVEL);
    gpio_set_level(LED_GPIO, pin_level);
    s_current_led_state = normalized;
}

/* =========================================================================
- 3. DRIVER ĐỌC CẢM BIẾN DHT22 TRÊN GPIO 27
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
        // [SỬA NẾU CẦN] Ngưỡng độ rộng xung HIGH phân biệt bit 0 (~26-28us) và bit 1 (~70us)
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

static float get_temperature_dht22(void) {
    int64_t now_us = esp_timer_get_time();
    if ((now_us - s_last_dht_read_us) >= DHT22_MIN_INTERVAL_US) {
        s_last_dht_read_us = now_us;
        float temp_c = 0.0f;
        float humi = 0.0f;
        esp_err_t err = dht22_read_temperature(DHT22_GPIO, &temp_c, &humi);
        if (err == ESP_OK) {
            s_last_valid_temp = temp_c;
            s_has_valid_temp = true;
        } else {
            ESP_LOGW(TAG, "DHT22 (GPIO27) loi: %s -> dung gia tri %s %.1f C",
                     esp_err_to_name(err),
                     s_has_valid_temp ? "gan nhat" : "mac dinh",
                     s_last_valid_temp);
        }
    }
    return s_last_valid_temp;
}

/* =========================================================================
- 4. NVS LƯU BỘ ĐẾM BOOT & CẤU HÌNH CỐ ĐỊNH A-CON
- ========================================================================= */
static uint32_t load_and_increment_boot_count(void) {
    nvs_handle_t handle;
    uint32_t boot = 0;
    if (nvs_open("m2_state", NVS_READWRITE, &handle) == ESP_OK) {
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

static void load_runtime_cfg_from_nvs(void) {
    /*
     * Fixed experiment firmware: A-CON only.
     * Do not restore a legacy CON/NON mode or an old run_id from NVS,
     * because that could label CON packets as an earlier A-NON run.
     * Change RUN_ID_DEFAULT in this source when starting a new experiment.
     */
    portENTER_CRITICAL(&s_cfg_mux);
    snprintf(s_run_id, sizeof(s_run_id), "%s", RUN_ID_DEFAULT);
    s_coap_mode = COAP_MODE_CON;
    portEXIT_CRITICAL(&s_cfg_mux);
}

static void print_stats_now(void) {
    char cur_run[48] = {0};
    coap_a_mode_t cur_mode = COAP_MODE_CON;
    source_stats_t st;

    portENTER_CRITICAL(&s_cfg_mux);
    snprintf(cur_run, sizeof(cur_run), "%s", s_run_id);
    cur_mode = s_coap_mode;
    st = s_stats;
    portEXIT_CRITICAL(&s_cfg_mux);

    ESP_LOGI(TAG, "STATS [run=%s, mode=%s, boot=%" PRIu32 "] gen=%" PRIu32 " enq=%" PRIu32
             " drop_src=%" PRIu32 " ok=%" PRIu32 " fail=%" PRIu32 " max_q=%" PRIu32,
             cur_run, (cur_mode == COAP_MODE_CON) ? "A-CON" : "A-NON",
             s_boot_count, st.generated, st.enqueued,
             st.dropped_src, st.send_ok, st.send_fail, st.max_queue);
}

/* =========================================================================
- 5. ĐỒNG BỘ SNTP LÚC KHỞI ĐỘNG (F1: KHÔNG TỰ ĐỒNG BỘ LẠI GIỮA CHỪNG)
- ========================================================================= */
static void sync_time_once_at_boot(void) {
    ESP_LOGI(TAG, "Dong bo SNTP tu %s...", GATEWAY_IP);
    esp_sntp_setoperatingmode(SNTP_OPMODE_POLL);
    esp_sntp_setservername(0, GATEWAY_IP);
    esp_sntp_set_sync_mode(SNTP_SYNC_MODE_IMMED);
    esp_sntp_init();

    int retry = 0;
    while (retry < 20) {
        time_t now = 0;
        time(&now);
        if (now >= 1704067200) { /* 2024-01-01: guard against epoch=1970 */
            s_epoch_time_valid = true;
            break;
        }
        vTaskDelay(pdMS_TO_TICKS(500));
        retry++;
    }

    esp_sntp_stop();

    time_t now = 0;
    struct tm timeinfo = {0};
    time(&now);
    localtime_r(&now, &timeinfo);

    if (s_epoch_time_valid) {
        ESP_LOGI(TAG, "SNTP OK: %s", asctime(&timeinfo));
    } else {
        ESP_LOGE(TAG, "SNTP NOT synchronized; Luong C se tu choi lenh can TTL cho den khi dong ho hop le");
    }
}

/* =========================================================================
- 6. WI-FI STA KẾT NỐI HOTSPOT GATEWAY
- ========================================================================= */
static void wifi_event_handler(void *arg, esp_event_base_t event_base,
                               int32_t event_id, void *event_data) {
    (void)arg;
    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
        esp_wifi_connect();
    } else if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_DISCONNECTED) {
        xEventGroupClearBits(s_net_events, WIFI_CONNECTED_BIT);
        ESP_LOGW(TAG, "Mat ket noi Wi-Fi, dang ket noi lai...");
        esp_wifi_connect();
    } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
        ip_event_got_ip_t *event = (ip_event_got_ip_t *)event_data;
        ESP_LOGI(TAG, "ESP32 da nhan IP: " IPSTR, IP2STR(&event->ip_info.ip));
        xEventGroupSetBits(s_net_events, WIFI_CONNECTED_BIT);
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

/* =========================================================================
- 7. COAP CLIENT A-CON (POST /telemetry) & COAP SERVER (LUỒNG C & /time)
- ========================================================================= */
static coap_response_t telemetry_resp_handler(coap_session_t *session,
                                              const coap_pdu_t *sent,
                                              const coap_pdu_t *received,
                                              const coap_mid_t id) {
    (void)session;
    (void)sent;
    (void)id;

    coap_pdu_code_t code = coap_pdu_get_code(received);
    // [KIỂM TRA] F5: chỉ coi mẫu đã được Gateway tiếp nhận khi nhận mã 2.04 Changed
    if (code == COAP_RESPONSE_CODE_CHANGED) {
        s_tx_got_204 = true;
        s_tx_done = true;
    } else if (COAP_RESPONSE_CLASS(code) >= 4) {
        s_tx_got_204 = false;
        s_tx_done = true;
    }
    /* Empty ACK (0.00): dừng truyền lại tầng CoAP nhưng tiếp tục chờ 2.04 */
    return COAP_RESPONSE_OK;
}

static void coap_nack_handler(coap_session_t *session,
                              const coap_pdu_t *sent,
                              const coap_nack_reason_t reason,
                              const coap_mid_t id) {
    (void)session;
    (void)sent;
    (void)id;
    ESP_LOGW(TAG, "CoAP NACK reason=%d", (int)reason);
    s_tx_got_204 = false;
    s_tx_done = true;
}

static bool send_telemetry_coap(telemetry_item_t *item) {
    coap_address_t dst;
    coap_address_init(&dst);
    dst.addr.sin.sin_family = AF_INET;
    dst.addr.sin.sin_port = htons(COAP_DEFAULT_PORT);
    if (inet_pton(AF_INET, GATEWAY_IP, &dst.addr.sin.sin_addr) != 1) {
        return false;
    }

    coap_context_t *ctx = coap_new_context(NULL);
    if (!ctx) {
        return false;
    }

    coap_session_t *session = coap_new_client_session(ctx, NULL, &dst, COAP_PROTO_UDP);
    if (!session) {
        coap_free_context(ctx);
        return false;
    }

    coap_register_response_handler(ctx, telemetry_resp_handler);
    coap_register_nack_handler(ctx, coap_nack_handler);

    bool is_con = (item->mode == COAP_MODE_CON);
    coap_pdu_type_t ptype = is_con ? COAP_MESSAGE_CON : COAP_MESSAGE_NON;
    coap_pdu_t *pdu = coap_pdu_init(ptype, COAP_REQUEST_CODE_POST,
                                    coap_new_message_id(session),
                                    coap_session_max_pdu_size(session));
    if (!pdu) {
        coap_session_release(session);
        coap_free_context(ctx);
        return false;
    }

    uint8_t token[4];
    size_t token_len = sizeof(token);
    coap_session_new_token(session, &token_len, token);
    coap_add_token(pdu, token_len, token);

    // [KIỂM TRA] Mục 5.2: POST coap://10.42.0.1/telemetry
    coap_optlist_t *optlist = NULL;
    coap_insert_optlist(&optlist,
                        coap_new_optlist(COAP_OPTION_URI_PATH,
                                         strlen("telemetry"),
                                         (const uint8_t *)"telemetry"));
    coap_add_optlist_pdu(pdu, &optlist);
    coap_delete_optlist(optlist);

    // [KIỂM TRA] Mục 5.1: payload gồm đủ run, dev, boot, seq, ts, v
    cJSON *root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "run", item->run);
    cJSON_AddStringToObject(root, "dev", item->dev);
    cJSON_AddNumberToObject(root, "boot", (double)item->boot);
    cJSON_AddNumberToObject(root, "seq", (double)item->seq);
    cJSON_AddNumberToObject(root, "ts", (double)item->ts_ms);
    cJSON_AddNumberToObject(root, "v", item->value);
    cJSON_AddStringToObject(root, "coap_mode",
                            item->mode == COAP_MODE_CON ? "CON" : "NON");
    char *payload_str = cJSON_PrintUnformatted(root);
    if (payload_str) {
        coap_add_data(pdu, strlen(payload_str), (const uint8_t *)payload_str);
    }

    s_tx_done = false;
    s_tx_got_204 = false;
    s_tx_sent_ok = false;

    item->t_send_start_us = esp_timer_get_time();
    coap_mid_t mid = coap_send(session, pdu);
    if (mid == COAP_INVALID_MID) {
        if (payload_str) cJSON_free(payload_str);
        cJSON_Delete(root);
        coap_session_release(session);
        coap_free_context(ctx);
        return false;
    }
    s_tx_sent_ok = true;

    bool ok = false;
    if (!is_con) {
        /* A-NON branch (unreachable in this fixed A-CON firmware) */
        coap_io_process(ctx, 50);
        item->t_done_us = esp_timer_get_time();
        ok = s_tx_sent_ok;
    } else {
        /* A-CON: chờ phản hồi 2.04 Changed (có truyền lại theo RFC 7252) */
        int64_t deadline_us = esp_timer_get_time() + COAP_CON_WAIT_US;
        while (!s_tx_done && esp_timer_get_time() < deadline_us) {
            coap_io_process(ctx, 100);
        }
        ok = s_tx_got_204;
        if (ok) {
            item->t_done_us = esp_timer_get_time();
        }
    }

    if (ok) {
        ESP_LOGI(TAG, "SENT [%s] seq=%" PRIu32 " run=%s t_gen=%" PRId64 " t_start=%" PRId64 " t_done=%" PRId64 " | %s",
                 is_con ? "A-CON" : "A-NON", item->seq, item->run,
                 item->t_gen_us, item->t_send_start_us, item->t_done_us,
                 payload_str ? payload_str : "");
    } else {
        ESP_LOGW(TAG, "SEND_FAIL [%s] seq=%" PRIu32 " run=%s",
                 is_con ? "A-CON" : "A-NON", item->seq, item->run);
    }

    if (payload_str) cJSON_free(payload_str);
    cJSON_Delete(root);
    coap_session_release(session);
    coap_free_context(ctx);
    return ok;
}

static const cmd_record_t *find_cmd_history(const char *cmd_id) {
    for (int i = 0; i < CMD_HISTORY_LEN; i++) {
        if (s_cmd_hist[i].valid && strcmp(s_cmd_hist[i].cmd_id, cmd_id) == 0) {
            return &s_cmd_hist[i];
        }
    }
    return NULL;
}

static void save_cmd_history(const char *cmd_id,
                             const char *status,
                             int ver,
                             int requested_led,
                             int led,
                             int64_t ts_ms,
                             int64_t ttl_ms,
                             int64_t t_applied_ms) {
    cmd_record_t *rec = &s_cmd_hist[s_cmd_hist_idx];
    memset(rec, 0, sizeof(*rec));
    snprintf(rec->cmd_id, sizeof(rec->cmd_id), "%s", cmd_id);
    snprintf(rec->status, sizeof(rec->status), "%s", status);
    rec->ver = ver;
    rec->requested_led = requested_led;
    rec->led = led;
    rec->ts_ms = ts_ms;
    rec->ttl_ms = ttl_ms;
    rec->t_applied_ms = t_applied_ms;
    rec->valid = true;
    s_cmd_hist_idx = (s_cmd_hist_idx + 1) % CMD_HISTORY_LEN;
}

static bool is_valid_cmd_id(const char *s) {
    if (s == NULL) return false;
    size_t n = strlen(s);
    if (n == 0 || n >= sizeof(((cmd_record_t *)0)->cmd_id)) return false;

    for (size_t i = 0; i < n; i++) {
        char c = s[i];
        if (!((c >= 'a' && c <= 'z') ||
              (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') ||
              c == '-' || c == '_' || c == '.' || c == ':')) {
            return false;
        }
    }
    return true;
}

static bool json_number_is_integer(const cJSON *item) {
    if (!cJSON_IsNumber(item) || !isfinite(item->valuedouble)) return false;
    return floor(item->valuedouble) == item->valuedouble;
}

/* CoAP Server: PUT /actuator/led (Luồng C - command contract) */
static void hnd_put_led(coap_resource_t *resource,
                        coap_session_t *session,
                        const coap_pdu_t *request,
                        const coap_string_t *query,
                        coap_pdu_t *response) {
    (void)resource;
    (void)session;
    (void)query;

    size_t len = 0;
    const uint8_t *data = NULL;
    if (!coap_get_data(request, &len, &data) || data == NULL || len == 0 || len > 512) {
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
        return;
    }

    char *buf = calloc(1, len + 1);
    if (!buf) {
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_INTERNAL_ERROR);
        return;
    }
    memcpy(buf, data, len);

    cJSON *root = cJSON_Parse(buf);
    free(buf);
    if (!root || !cJSON_IsObject(root)) {
        cJSON_Delete(root);
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
        return;
    }

    const cJSON *j_cmd_id = cJSON_GetObjectItemCaseSensitive(root, "cmd_id");
    const cJSON *j_ver = cJSON_GetObjectItemCaseSensitive(root, "ver");
    const cJSON *j_ts = cJSON_GetObjectItemCaseSensitive(root, "ts");
    const cJSON *j_ttl = cJSON_GetObjectItemCaseSensitive(root, "ttl_ms");
    const cJSON *j_led = cJSON_GetObjectItemCaseSensitive(root, "led");

    bool valid = cJSON_IsString(j_cmd_id) &&
                 json_number_is_integer(j_ver) &&
                 json_number_is_integer(j_ts) &&
                 json_number_is_integer(j_ttl) &&
                 json_number_is_integer(j_led);

    if (!valid) {
        cJSON_Delete(root);
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
        return;
    }

    const char *cmd_id_in = j_cmd_id->valuestring;
    double ver_d = j_ver->valuedouble;
    double ts_d = j_ts->valuedouble;
    double ttl_d = j_ttl->valuedouble;
    double led_d = j_led->valuedouble;

    if (!is_valid_cmd_id(cmd_id_in) ||
        ver_d < 1 || ver_d > 2147483647.0 ||
        ts_d < 1 || ts_d > 9007199254740991.0 ||
        ttl_d < 1 || ttl_d > 86400000.0 ||
        (led_d != 0.0 && led_d != 1.0)) {
        cJSON_Delete(root);
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
        return;
    }

    char cmd_id[40];
    snprintf(cmd_id, sizeof(cmd_id), "%s", cmd_id_in);
    int ver = (int)ver_d;
    int64_t ts_ms = (int64_t)ts_d;
    int64_t ttl_ms = (int64_t)ttl_d;
    int requested_led = (int)led_d;
    cJSON_Delete(root);

    /* TTL cannot be evaluated safely with a 1970/unset system clock. */
    if (!s_epoch_time_valid) {
        ESP_LOGE(TAG, "CMD rejected: system clock is not synchronized");
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_SERVICE_UNAVAILABLE);
        return;
    }

    int64_t now_ms = now_epoch_ms();
    const char *status = "applied";
    int result_led = s_current_led_state;
    int64_t t_applied = 0;

    /*
     * The CoAP server task handles requests sequentially, so this command
     * state machine is serialized. Check duplicate before TTL/version:
     * retransmitting an already-seen cmd_id must never execute it again.
     */
    const cmd_record_t *dup = find_cmd_history(cmd_id);
    if (dup != NULL) {
        /* Reusing one cmd_id for a different command is a contract violation. */
        if (dup->ver != ver ||
            dup->requested_led != requested_led ||
            dup->ts_ms != ts_ms ||
            dup->ttl_ms != ttl_ms) {
            coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
            return;
        }

        status = "duplicate";
        result_led = dup->led;
        t_applied = dup->t_applied_ms;
    } else if (ts_ms > now_ms + 2000) {
        /* Future timestamps beyond 2 s indicate clock skew or bad input. */
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
        return;
    } else if ((now_ms - ts_ms) > ttl_ms) {
        status = "expired";
        result_led = s_current_led_state;
    } else if (ver <= s_last_applied_ver) {
        status = "stale";
        result_led = s_current_led_state;
    } else {
        /* Apply hardware output only after all validation has passed. */
        write_led_hardware(requested_led);
        s_last_applied_ver = ver;
        result_led = requested_led;
        t_applied = now_epoch_ms();
        status = "applied";
    }

    /*
     * Cache every well-formed terminal result, not only applied commands.
     * A repeated expired/stale command therefore cannot change its outcome.
     */
    save_cmd_history(cmd_id, status, ver, requested_led,
                     result_led, ts_ms, ttl_ms, t_applied);

    ESP_LOGI(TAG,
             "CMD /actuator/led cmd_id=%s ver=%d requested_led=%d result_led=%d -> %s",
             cmd_id, ver, requested_led, result_led, status);

    char resp_json[192];
    int rlen = snprintf(resp_json, sizeof(resp_json),
                        "{\"cmd_id\":\"%s\",\"ver\":%d,\"led\":%d,\"status\":\"%s\",\"t_applied\":%" PRId64 "}",
                        cmd_id, ver, result_led, status, t_applied);

    if (rlen <= 0 || (size_t)rlen >= sizeof(resp_json)) {
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_INTERNAL_ERROR);
        return;
    }

    /* Business outcomes are returned as 2.04; status carries the result. */
    coap_pdu_set_code(response, COAP_RESPONSE_CODE_CHANGED);
    coap_add_data(response, (size_t)rlen, (const uint8_t *)resp_json);
}

/* CoAP Server: PUT /control/run
 * STOP: pause sampling, then wait for sampler and sender/queue to become idle.
 * START: resume periodic sampling. The periodic timer itself remains active.
 * Payload: {"action":"STOP"} or {"action":"START"}
 */
static void hnd_put_run(coap_resource_t *resource,
                        coap_session_t *session,
                        const coap_pdu_t *request,
                        const coap_string_t *query,
                        coap_pdu_t *response) {
    (void)resource;
    (void)session;
    (void)query;

    size_t len = 0;
    const uint8_t *data = NULL;
    if (!coap_get_data(request, &len, &data) || data == NULL || len == 0 || len > 128) {
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
        return;
    }

    char *buf = calloc(1, len + 1);
    if (buf == NULL) {
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_INTERNAL_ERROR);
        return;
    }
    memcpy(buf, data, len);

    cJSON *root = cJSON_Parse(buf);
    free(buf);
    if (root == NULL || !cJSON_IsObject(root)) {
        cJSON_Delete(root);
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
        return;
    }

    const cJSON *j_action = cJSON_GetObjectItemCaseSensitive(root, "action");
    if (!cJSON_IsString(j_action) || j_action->valuestring == NULL) {
        cJSON_Delete(root);
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
        return;
    }

    char action[8] = {0};
    snprintf(action, sizeof(action), "%s", j_action->valuestring);
    cJSON_Delete(root);

    if (strcasecmp(action, "STOP") == 0) {
        portENTER_CRITICAL(&s_cfg_mux);
        s_run_enabled = false;
        portEXIT_CRITICAL(&s_cfg_mux);

        ESP_LOGI(TAG, "RUN CONTROL: STOP requested; pausing new samples and draining queue");

        /* Require a stable idle interval to cover the short dequeue->busy flag
         * transition in the sender task. Do not change mode until this succeeds. */
        const int64_t deadline_us = esp_timer_get_time() + 120000000LL;
        int stable_idle_ms = 0;

        while (esp_timer_get_time() < deadline_us) {
            bool sampler_busy_now;
            bool sender_busy_now;

            portENTER_CRITICAL(&s_cfg_mux);
            sampler_busy_now = s_sampler_busy;
            sender_busy_now = s_sender_busy;
            portEXIT_CRITICAL(&s_cfg_mux);

            UBaseType_t queued = uxQueueMessagesWaiting(s_send_queue);
            if (!sampler_busy_now && !sender_busy_now && queued == 0) {
                vTaskDelay(pdMS_TO_TICKS(100));
                portENTER_CRITICAL(&s_cfg_mux);
                sampler_busy_now = s_sampler_busy;
                sender_busy_now = s_sender_busy;
                portEXIT_CRITICAL(&s_cfg_mux);
                queued = uxQueueMessagesWaiting(s_send_queue);

                if (!sampler_busy_now && !sender_busy_now && queued == 0) {
                    stable_idle_ms += 100;
                    if (stable_idle_ms >= 300) {
                        const char *ok_json =
                            "{\"status\":\"stopped\",\"queue_remaining\":0,\"sampling\":\"paused\"}";
                        coap_pdu_set_code(response, COAP_RESPONSE_CODE_CHANGED);
                        coap_add_data(response, strlen(ok_json), (const uint8_t *)ok_json);
                        ESP_LOGI(TAG, "RUN CONTROL: STOPPED; queue drained");
                        return;
                    }
                } else {
                    stable_idle_ms = 0;
                }
            } else {
                stable_idle_ms = 0;
            }

            vTaskDelay(pdMS_TO_TICKS(100));
        }

        char busy_json[128];
        snprintf(busy_json, sizeof(busy_json),
                 "{\"status\":\"draining_timeout\",\"queue_remaining\":%u,\"sampling\":\"paused\"}",
                 (unsigned)uxQueueMessagesWaiting(s_send_queue));
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_SERVICE_UNAVAILABLE);
        coap_add_data(response, strlen(busy_json), (const uint8_t *)busy_json);
        ESP_LOGW(TAG, "RUN CONTROL: STOP timeout; queue_remaining=%u",
                 (unsigned)uxQueueMessagesWaiting(s_send_queue));
        return;
    }

    if (strcasecmp(action, "START") == 0) {
        portENTER_CRITICAL(&s_cfg_mux);
        bool sampler_busy_now = s_sampler_busy;
        bool sender_busy_now = s_sender_busy;
        portEXIT_CRITICAL(&s_cfg_mux);

        if (sampler_busy_now || sender_busy_now ||
            uxQueueMessagesWaiting(s_send_queue) != 0) {
            const char *busy_json =
                "{\"status\":\"busy\",\"reason\":\"queue_not_empty\"}";
            coap_pdu_set_code(response, COAP_RESPONSE_CODE_SERVICE_UNAVAILABLE);
            coap_add_data(response, strlen(busy_json), (const uint8_t *)busy_json);
            return;
        }

        portENTER_CRITICAL(&s_cfg_mux);
        s_run_enabled = true;
        portEXIT_CRITICAL(&s_cfg_mux);

        const char *ok_json =
            "{\"status\":\"started\",\"queue_remaining\":0,\"sampling\":\"running\"}";
        coap_pdu_set_code(response, COAP_RESPONSE_CODE_CHANGED);
        coap_add_data(response, strlen(ok_json), (const uint8_t *)ok_json);
        ESP_LOGI(TAG, "RUN CONTROL: STARTED; periodic sampling resumed");
        return;
    }

    coap_pdu_set_code(response, COAP_RESPONSE_CODE_BAD_REQUEST);
}

/* CoAP Server: GET /time (F1 & Mục 6.7: kiểm tra độ lệch đồng hồ) */
static void hnd_get_time(coap_resource_t *resource,
                         coap_session_t *session,
                         const coap_pdu_t *request,
                         const coap_string_t *query,
                         coap_pdu_t *response) {
    (void)resource;
    (void)session;
    (void)request;
    (void)query;

    char buf[64];
    int len = snprintf(buf, sizeof(buf), "{\"t_esp_ms\":%" PRId64 "}", now_epoch_ms());
    coap_pdu_set_code(response, COAP_RESPONSE_CODE_CONTENT); /* 2.05 */
    coap_add_data(response, (size_t)len, (const uint8_t *)buf);
}

static void coap_server_task(void *arg) {
    (void)arg;
    coap_address_t listen_addr;
    coap_address_init(&listen_addr);
    listen_addr.addr.sin.sin_family = AF_INET;
    listen_addr.addr.sin.sin_port = htons(COAP_DEFAULT_PORT);
    listen_addr.addr.sin.sin_addr.s_addr = INADDR_ANY;

    coap_context_t *ctx = coap_new_context(&listen_addr);
    if (!ctx) {
        ESP_LOGE(TAG, "Failed to create CoAP server context");
        vTaskDelete(NULL);
        return;
    }

    coap_endpoint_t *ep = coap_new_endpoint(ctx, &listen_addr, COAP_PROTO_UDP);
    if (!ep) {
        ESP_LOGE(TAG, "Failed to create CoAP UDP endpoint");
        coap_free_context(ctx);
        vTaskDelete(NULL);
        return;
    }

    coap_resource_t *r_led = coap_resource_init(coap_make_str_const("actuator/led"), 0);
    coap_register_handler(r_led, COAP_REQUEST_PUT, hnd_put_led);
    coap_add_resource(ctx, r_led);

    coap_resource_t *r_run = coap_resource_init(coap_make_str_const("control/run"), 0);
    coap_register_handler(r_run, COAP_REQUEST_PUT, hnd_put_run);
    coap_add_resource(ctx, r_run);

    coap_resource_t *r_time = coap_resource_init(coap_make_str_const("time"), 0);
    coap_register_handler(r_time, COAP_REQUEST_GET, hnd_get_time);
    coap_add_resource(ctx, r_time);

    ESP_LOGI(TAG, "CoAP server listening on UDP 5683 (/actuator/led, /control/run, /time)");
    ESP_LOGI(TAG, "Fixed telemetry mode: A-CON; remote STOP/START remains enabled");
    while (1) {
        coap_io_process(ctx, 100);
    }
}

/* =========================================================================
- 8. TASK SINH MẪU, TASK GỬI COAP, GIÁM SÁT & ĐIỀU KHIỂN TỪ XA QUA COAP
- ========================================================================= */
static void sample_timer_cb(void *arg) {
    (void)arg;
    bool enabled;
    portENTER_CRITICAL(&s_cfg_mux);
    enabled = s_run_enabled;
    portEXIT_CRITICAL(&s_cfg_mux);

    if (enabled && s_sampler_task_handle != NULL) {
        xTaskNotifyGive(s_sampler_task_handle);
    }
}

static void dht22_sampler_task(void *pvParameters) {
    (void)pvParameters;
    gpio_set_pull_mode(DHT22_GPIO, GPIO_PULLUP_ONLY);

    while (1) {
        ulTaskNotifyTake(pdTRUE, portMAX_DELAY);
        telemetry_item_t item = {0};
        int64_t t_gen = esp_timer_get_time();
        int64_t ts_ms = now_epoch_ms();

        /* STOP may have raced with a timer notification. Check run state and
         * mark sampler busy atomically before touching the sensor/queue. */
        portENTER_CRITICAL(&s_cfg_mux);
        if (!s_run_enabled) {
            portEXIT_CRITICAL(&s_cfg_mux);
            continue;
        }
        s_sampler_busy = true;
        snprintf(item.run, sizeof(item.run), "%s", s_run_id);
        item.mode = COAP_MODE_CON;
        s_stats.generated++;
        s_seq_counter++;
        item.seq = s_seq_counter;
        portEXIT_CRITICAL(&s_cfg_mux);

        float temp_c = get_temperature_dht22();
        snprintf(item.dev, sizeof(item.dev), "%s", DEV_ID);
        item.boot = s_boot_count;
        item.ts_ms = ts_ms;
        item.value = temp_c;
        item.t_gen_us = t_gen;

        if (xQueueSend(s_send_queue, &item, 0) == pdTRUE) {
            UBaseType_t cur_len = uxQueueMessagesWaiting(s_send_queue);
            portENTER_CRITICAL(&s_cfg_mux);
            s_stats.enqueued++;
            if ((uint32_t)cur_len > s_stats.max_queue) {
                s_stats.max_queue = (uint32_t)cur_len;
            }
            portEXIT_CRITICAL(&s_cfg_mux);
        } else {
            portENTER_CRITICAL(&s_cfg_mux);
            s_stats.dropped_src++;
            portEXIT_CRITICAL(&s_cfg_mux);
        }

        portENTER_CRITICAL(&s_cfg_mux);
        s_sampler_busy = false;
        portEXIT_CRITICAL(&s_cfg_mux);
    }
}

static void coap_sender_task(void *pvParameters) {
    (void)pvParameters;
    telemetry_item_t item;
    while (1) {
        if (xQueueReceive(s_send_queue, &item, portMAX_DELAY) == pdTRUE) {
            portENTER_CRITICAL(&s_cfg_mux);
            s_sender_busy = true;
            portEXIT_CRITICAL(&s_cfg_mux);

            bool ok = send_telemetry_coap(&item);
            portENTER_CRITICAL(&s_cfg_mux);
            if (ok) {
                s_stats.send_ok++;
            } else {
                s_stats.send_fail++;
            }
            s_sender_busy = false;
            portEXIT_CRITICAL(&s_cfg_mux);
        }
    }
}

static void stats_monitor_task(void *pvParameters) {
    (void)pvParameters;
    while (1) {
        // [SỬA NẾU CẦN] Chu kỳ in thống kê định kỳ ra log (ms)
        vTaskDelay(pdMS_TO_TICKS(10000));
        print_stats_now();
    }
}

void app_main(void) {
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ESP_ERROR_CHECK(nvs_flash_init());
    }

    gpio_reset_pin(LED_GPIO);
    gpio_set_direction(LED_GPIO, GPIO_MODE_OUTPUT);
    write_led_hardware(0);

    s_boot_count = load_and_increment_boot_count();
    load_runtime_cfg_from_nvs();
    s_send_queue = xQueueCreate(SEND_QUEUE_LEN, sizeof(telemetry_item_t));

    wifi_init_sta();
    sync_time_once_at_boot();

    xTaskCreate(dht22_sampler_task, "dht22_sampler", 4096, NULL, 6, &s_sampler_task_handle);
    xTaskCreate(coap_sender_task, "coap_sender", 4096, NULL, 5, NULL);
    xTaskCreate(coap_server_task, "coap_srv", 4096, NULL, 5, NULL);
    xTaskCreate(stats_monitor_task, "stats_mon", 3072, NULL, 3, NULL);

    esp_timer_create_args_t timer_args = {
        .callback = &sample_timer_cb,
        .name = "sample_timer"
    };
    esp_timer_handle_t sample_timer = NULL;
    ESP_ERROR_CHECK(esp_timer_create(&timer_args, &sample_timer));
    ESP_ERROR_CHECK(esp_timer_start_periodic(sample_timer, (uint64_t)SAMPLE_PERIOD_MS * 1000ULL));
}
