#include "mqtt_protocol.h"
#include "board.h"
#include "application.h"
#include "settings.h"

#include <algorithm>
#include <esp_log.h>
#include <cstring>
#include <arpa/inet.h>
#include "assets/lang_config.h"

#define TAG "MQTT"

namespace {
constexpr int kReconnectIntervalsSec[] = {1, 2, 5, 10, 30, 60};
constexpr uint32_t kServerHelloTimeoutMs = 10000;
} // namespace

MqttProtocol::MqttProtocol() {
    event_group_handle_ = xEventGroupCreate();
    mbedtls_aes_init(&aes_ctx_);

    // Initialize reconnect timer
    esp_timer_create_args_t reconnect_timer_args = {
        .callback = [](void* arg) {
            auto* protocol = static_cast<MqttProtocol*>(arg);
            auto alive = protocol->alive_;
            Application::GetInstance().Schedule([protocol, alive]() {
                if (*alive) {
                    protocol->EnsureConnected(false);
                }
            });
        },
        .arg = this,
        .dispatch_method = ESP_TIMER_TASK,
        .name = "mqtt_reconnect",
        .skip_unhandled_events = true,
    };
    esp_timer_create(&reconnect_timer_args, &reconnect_timer_);
}

MqttProtocol::~MqttProtocol() {
    ESP_LOGI(TAG, "MqttProtocol deinit");
    
    // Mark as dead first to prevent any pending scheduled tasks from executing
    *alive_ = false;
    maintain_connection_ = false;
    
    if (reconnect_timer_ != nullptr) {
        esp_timer_stop(reconnect_timer_);
        esp_timer_delete(reconnect_timer_);
        reconnect_timer_ = nullptr;
    }

    udp_.reset();
    mqtt_.reset();
    mbedtls_aes_free(&aes_ctx_);
    
    if (event_group_handle_ != nullptr) {
        vEventGroupDelete(event_group_handle_);
        event_group_handle_ = nullptr;
    }
}

bool MqttProtocol::Start() {
    maintain_connection_ = true;
    return EnsureConnected(false);
}

bool MqttProtocol::StartMqttClient(bool report_error) {
    if (mqtt_ != nullptr && mqtt_->IsConnected()) {
        return true;
    }

    if (mqtt_ != nullptr) {
        mqtt_.reset();
    }

    Settings settings("mqtt", false);
    auto endpoint = settings.GetString("endpoint");
    auto client_id = settings.GetString("client_id");
    auto username = settings.GetString("username");
    auto password = settings.GetString("password");
    int keepalive_interval = settings.GetInt("keepalive", 240);
    publish_topic_ = settings.GetString("publish_topic");

    if (endpoint.empty()) {
        ESP_LOGW(TAG, "MQTT endpoint is not specified");
        if (report_error) {
            SetError(Lang::Strings::SERVER_NOT_FOUND);
        }
        ScheduleReconnect(false);
        return false;
    }

    auto network = Board::GetInstance().GetNetwork();
    mqtt_ = network->CreateMqtt(0);
    if (mqtt_ == nullptr) {
        ESP_LOGE(TAG, "Failed to create MQTT client");
        if (report_error) {
            SetError(Lang::Strings::SERVER_NOT_CONNECTED);
        }
        ScheduleReconnect(false);
        return false;
    }
    mqtt_->SetKeepAlive(keepalive_interval);

    mqtt_->OnDisconnected([this]() {
        ESP_LOGW(TAG, "MQTT disconnected");
        CloseAudioChannelInternal(false, true);
        if (on_disconnected_ != nullptr) {
            on_disconnected_();
        }
        ScheduleReconnect(false);
    });

    mqtt_->OnConnected([this]() {
        ESP_LOGI(TAG, "MQTT connected");
        if (on_connected_ != nullptr) {
            on_connected_();
        }
        auto alive = alive_;
        Application::GetInstance().Schedule([this, alive]() {
            if (*alive) {
                EnsureConnected(false);
            }
        });
    });

    mqtt_->OnMessage([this](const std::string& topic, const std::string& payload) {
        (void)topic;
        cJSON* root = cJSON_Parse(payload.c_str());
        if (root == nullptr) {
            ESP_LOGE(TAG, "Failed to parse json message %s", payload.c_str());
            return;
        }
        cJSON* type = cJSON_GetObjectItem(root, "type");
        if (!cJSON_IsString(type)) {
            ESP_LOGE(TAG, "Message type is invalid");
            cJSON_Delete(root);
            return;
        }

        if (strcmp(type->valuestring, "hello") == 0) {
            ParseServerHello(root);
        } else if (strcmp(type->valuestring, "goodbye") == 0) {
            auto session_id = cJSON_GetObjectItem(root, "session_id");
            ESP_LOGI(TAG, "Received goodbye message, session_id: %s", session_id ? session_id->valuestring : "null");
            if (session_id == nullptr || session_id_ == session_id->valuestring) {
                auto alive = alive_;
                Application::GetInstance().Schedule([this, alive]() {
                    if (*alive) {
                        CloseAudioChannelInternal(false, true);
                        ScheduleReconnect(true);
                    }
                });
            }
        } else if (on_incoming_json_ != nullptr) {
            on_incoming_json_(root);
        }
        cJSON_Delete(root);
        last_incoming_time_ = std::chrono::steady_clock::now();
    });

    ESP_LOGI(TAG, "Connecting to endpoint %s", endpoint.c_str());
    std::string broker_address;
    int broker_port = 8883;
    size_t pos = endpoint.find(':');
    if (pos != std::string::npos) {
        broker_address = endpoint.substr(0, pos);
        broker_port = std::stoi(endpoint.substr(pos + 1));
    } else {
        broker_address = endpoint;
    }
    if (!mqtt_->Connect(broker_address, broker_port, client_id, username, password)) {
        ESP_LOGE(TAG, "Failed to connect to endpoint, code=%d", mqtt_->GetLastError());
        if (report_error) {
            SetError(Lang::Strings::SERVER_NOT_CONNECTED);
        }
        ScheduleReconnect(false);
        return false;
    }

    ESP_LOGI(TAG, "Connected to endpoint");
    return true;
}

bool MqttProtocol::EnsureConnected(bool report_error) {
    if (!StartMqttClient(report_error)) {
        return false;
    }

    if (udp_ != nullptr && !error_occurred_) {
        ResetReconnectBackoff();
        return true;
    }

    if (!OpenAudioChannelInternal(report_error)) {
        ScheduleReconnect(false);
        return false;
    }

    ResetReconnectBackoff();
    return true;
}

bool MqttProtocol::SendText(const std::string& text) {
    if (mqtt_ == nullptr || !mqtt_->IsConnected() || publish_topic_.empty()) {
        return false;
    }
    if (!mqtt_->Publish(publish_topic_, text)) {
        ESP_LOGE(TAG, "Failed to publish message: %s", text.c_str());
        SetError(Lang::Strings::SERVER_ERROR);
        return false;
    }
    return true;
}

bool MqttProtocol::SendAudio(std::unique_ptr<AudioStreamPacket> packet) {
    std::lock_guard<std::mutex> lock(channel_mutex_);
    if (udp_ == nullptr) {
        return false;
    }

    std::string nonce(aes_nonce_);
    *(uint16_t*)&nonce[2] = htons(packet->payload.size());
    *(uint32_t*)&nonce[8] = htonl(packet->timestamp);
    *(uint32_t*)&nonce[12] = htonl(++local_sequence_);

    std::string encrypted;
    encrypted.resize(aes_nonce_.size() + packet->payload.size());
    memcpy(encrypted.data(), nonce.data(), nonce.size());

    size_t nc_off = 0;
    uint8_t stream_block[16] = {0};
    if (mbedtls_aes_crypt_ctr(&aes_ctx_, packet->payload.size(), &nc_off, (uint8_t*)nonce.c_str(), stream_block,
        (uint8_t*)packet->payload.data(), (uint8_t*)&encrypted[nonce.size()]) != 0) {
        ESP_LOGE(TAG, "Failed to encrypt audio data");
        return false;
    }

    return udp_->Send(encrypted) > 0;
}

void MqttProtocol::CloseAudioChannel() {
    CloseAudioChannelInternal(true, true);
}

void MqttProtocol::CloseAudioChannelInternal(bool send_goodbye, bool notify_closed) {
    {
        std::lock_guard<std::mutex> lock(channel_mutex_);
        if (closing_channel_) {
            return;
        }
        closing_channel_ = true;
        udp_.reset();
        closing_channel_ = false;
    }

    if (send_goodbye && mqtt_ != nullptr && mqtt_->IsConnected() && !publish_topic_.empty() && !session_id_.empty()) {
        std::string message = "{";
        message += "\"session_id\":\"" + session_id_ + "\",";
        message += "\"type\":\"goodbye\"";
        message += "}";
        mqtt_->Publish(publish_topic_, message);
    }
    session_id_.clear();

    if (notify_closed && on_audio_channel_closed_ != nullptr) {
        on_audio_channel_closed_();
    }
}

bool MqttProtocol::OpenAudioChannel() {
    maintain_connection_ = true;
    return EnsureConnected(true);
}

bool MqttProtocol::OpenAudioChannelInternal(bool report_error) {
    if (udp_ != nullptr && !error_occurred_) {
        return true;
    }
    if (opening_channel_) {
        return false;
    }

    opening_channel_ = true;
    error_occurred_ = false;
    session_id_.clear();
    xEventGroupClearBits(event_group_handle_, MQTT_PROTOCOL_SERVER_HELLO_EVENT);

    auto message = GetHelloMessage();
    bool hello_sent = report_error ? SendText(message)
                                   : (mqtt_ != nullptr && mqtt_->IsConnected() && !publish_topic_.empty() &&
                                      mqtt_->Publish(publish_topic_, message));
    if (!hello_sent) {
        ESP_LOGE(TAG, "Failed to send MQTT hello message");
        opening_channel_ = false;
        if (report_error) {
            SetError(Lang::Strings::SERVER_ERROR);
        }
        return false;
    }

    EventBits_t bits = xEventGroupWaitBits(event_group_handle_, MQTT_PROTOCOL_SERVER_HELLO_EVENT, pdTRUE, pdFALSE,
        pdMS_TO_TICKS(kServerHelloTimeoutMs));
    if (!(bits & MQTT_PROTOCOL_SERVER_HELLO_EVENT)) {
        ESP_LOGE(TAG, "Failed to receive server hello");
        opening_channel_ = false;
        if (report_error) {
            SetError(Lang::Strings::SERVER_TIMEOUT);
        }
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(channel_mutex_);
        auto network = Board::GetInstance().GetNetwork();
        udp_ = network->CreateUdp(2);
        if (udp_ == nullptr) {
            ESP_LOGE(TAG, "Failed to create UDP client");
            opening_channel_ = false;
            if (report_error) {
                SetError(Lang::Strings::SERVER_NOT_CONNECTED);
            }
            return false;
        }

        udp_->OnMessage([this](const std::string& data) {
        /*
         * UDP Encrypted OPUS Packet Format:
         * |type 1u|flags 1u|payload_len 2u|ssrc 4u|timestamp 4u|sequence 4u|
         * |payload payload_len|
         */
        if (data.size() < aes_nonce_.size()) {
            ESP_LOGE(TAG, "Invalid audio packet size: %zu", data.size());
            return;
        }
        if (data[0] != 0x01) {
            ESP_LOGE(TAG, "Invalid audio packet type: %x", data[0]);
            return;
        }
        uint32_t timestamp = ntohl(*(uint32_t*)&data[8]);
        uint32_t sequence = ntohl(*(uint32_t*)&data[12]);
        if (sequence < remote_sequence_) {
            ESP_LOGW(TAG, "Received audio packet with old sequence: %lu, expected: %lu", sequence, remote_sequence_);
            return;
        }
        if (sequence != remote_sequence_ + 1) {
            ESP_LOGW(TAG, "Received audio packet with wrong sequence: %lu, expected: %lu", sequence, remote_sequence_ + 1);
        }

        size_t decrypted_size = data.size() - aes_nonce_.size();
        size_t nc_off = 0;
        uint8_t stream_block[16] = {0};
        auto nonce = (uint8_t*)data.data();
        auto encrypted = (uint8_t*)data.data() + aes_nonce_.size();
        auto packet = std::make_unique<AudioStreamPacket>();
        packet->sample_rate = server_sample_rate_;
        packet->frame_duration = server_frame_duration_;
        packet->timestamp = timestamp;
        packet->payload.resize(decrypted_size);
        int ret = mbedtls_aes_crypt_ctr(&aes_ctx_, decrypted_size, &nc_off, nonce, stream_block, encrypted, (uint8_t*)packet->payload.data());
        if (ret != 0) {
            ESP_LOGE(TAG, "Failed to decrypt audio data, ret: %d", ret);
            return;
        }
        if (on_incoming_audio_ != nullptr) {
            on_incoming_audio_(std::move(packet));
        }
        remote_sequence_ = sequence;
        last_incoming_time_ = std::chrono::steady_clock::now();
        });

        udp_->Connect(udp_server_, udp_port_);
    }
    opening_channel_ = false;
    last_incoming_time_ = std::chrono::steady_clock::now();
    if (on_audio_channel_opened_ != nullptr) {
        on_audio_channel_opened_();
    }
    return true;
}

void MqttProtocol::ScheduleReconnect(bool immediate) {
    if (!maintain_connection_ || reconnect_timer_ == nullptr || !*alive_) {
        return;
    }

    esp_timer_stop(reconnect_timer_);

    if (immediate) {
        auto alive = alive_;
        Application::GetInstance().Schedule([this, alive]() {
            if (*alive) {
                EnsureConnected(false);
            }
        });
        return;
    }

    constexpr size_t kRetryCount = sizeof(kReconnectIntervalsSec) / sizeof(kReconnectIntervalsSec[0]);
    size_t index = std::min(reconnect_attempt_, kRetryCount - 1);
    int delay_seconds = kReconnectIntervalsSec[index];
    reconnect_attempt_ = std::min(reconnect_attempt_ + 1, kRetryCount - 1);
    ESP_LOGI(TAG, "Schedule MQTT/UDP reconnect in %d seconds", delay_seconds);
    esp_timer_start_once(reconnect_timer_, static_cast<uint64_t>(delay_seconds) * 1000000ULL);
}

void MqttProtocol::ResetReconnectBackoff() {
    reconnect_attempt_ = 0;
    if (reconnect_timer_ != nullptr) {
        esp_timer_stop(reconnect_timer_);
    }
}

std::string MqttProtocol::GetHelloMessage() {
    // 发送 hello 消息申请 UDP 通道
    cJSON* root = cJSON_CreateObject();
    cJSON_AddStringToObject(root, "type", "hello");
    cJSON_AddNumberToObject(root, "version", 3);
    cJSON_AddStringToObject(root, "transport", "udp");
    cJSON* features = cJSON_CreateObject();
#if CONFIG_USE_SERVER_AEC
    cJSON_AddBoolToObject(features, "aec", true);
#endif
    cJSON_AddBoolToObject(features, "mcp", true);
    cJSON_AddItemToObject(root, "features", features);
    cJSON* audio_params = cJSON_CreateObject();
    cJSON_AddStringToObject(audio_params, "format", "opus");
    cJSON_AddNumberToObject(audio_params, "sample_rate", 16000);
    cJSON_AddNumberToObject(audio_params, "channels", 1);
    cJSON_AddNumberToObject(audio_params, "frame_duration", OPUS_FRAME_DURATION_MS);
    cJSON_AddItemToObject(root, "audio_params", audio_params);
    auto json_str = cJSON_PrintUnformatted(root);
    std::string message(json_str);
    cJSON_free(json_str);
    cJSON_Delete(root);
    return message;
}

void MqttProtocol::ParseServerHello(const cJSON* root) {
    auto transport = cJSON_GetObjectItem(root, "transport");
    if (transport == nullptr || strcmp(transport->valuestring, "udp") != 0) {
        ESP_LOGE(TAG, "Unsupported transport: %s", transport->valuestring);
        return;
    }

    auto session_id = cJSON_GetObjectItem(root, "session_id");
    if (cJSON_IsString(session_id)) {
        session_id_ = session_id->valuestring;
        ESP_LOGI(TAG, "Session ID: %s", session_id_.c_str());
    }

    // Get sample rate from hello message
    auto audio_params = cJSON_GetObjectItem(root, "audio_params");
    if (cJSON_IsObject(audio_params)) {
        auto sample_rate = cJSON_GetObjectItem(audio_params, "sample_rate");
        if (cJSON_IsNumber(sample_rate)) {
            server_sample_rate_ = sample_rate->valueint;
        }
        auto frame_duration = cJSON_GetObjectItem(audio_params, "frame_duration");
        if (cJSON_IsNumber(frame_duration)) {
            server_frame_duration_ = frame_duration->valueint;
        }
    }

    auto udp = cJSON_GetObjectItem(root, "udp");
    if (!cJSON_IsObject(udp)) {
        ESP_LOGE(TAG, "UDP is not specified");
        return;
    }
    udp_server_ = cJSON_GetObjectItem(udp, "server")->valuestring;
    udp_port_ = cJSON_GetObjectItem(udp, "port")->valueint;
    auto key = cJSON_GetObjectItem(udp, "key")->valuestring;
    auto nonce = cJSON_GetObjectItem(udp, "nonce")->valuestring;

    // auto encryption = cJSON_GetObjectItem(udp, "encryption")->valuestring;
    // ESP_LOGI(TAG, "UDP server: %s, port: %d, encryption: %s", udp_server_.c_str(), udp_port_, encryption);
    aes_nonce_ = DecodeHexString(nonce);
    mbedtls_aes_free(&aes_ctx_);
    mbedtls_aes_init(&aes_ctx_);
    mbedtls_aes_setkey_enc(&aes_ctx_, (const unsigned char*)DecodeHexString(key).c_str(), 128);
    local_sequence_ = 0;
    remote_sequence_ = 0;
    xEventGroupSetBits(event_group_handle_, MQTT_PROTOCOL_SERVER_HELLO_EVENT);
}

// 辅助函数，将单个十六进制字符转换为对应的数值
static inline uint8_t CharToHex(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return 0;  // 对于无效输入，返回0
}

std::string MqttProtocol::DecodeHexString(const std::string& hex_string) {
    std::string decoded;
    decoded.reserve(hex_string.size() / 2);
    for (size_t i = 0; i < hex_string.size(); i += 2) {
        char byte = (CharToHex(hex_string[i]) << 4) | CharToHex(hex_string[i + 1]);
        decoded.push_back(byte);
    }
    return decoded;
}

bool MqttProtocol::IsAudioChannelOpened() const {
    return udp_ != nullptr && !error_occurred_;
}
