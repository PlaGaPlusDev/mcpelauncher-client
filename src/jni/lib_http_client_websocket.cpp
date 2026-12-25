#include "lib_http_client_websocket.h"
#include "../util.h"
#include <log.h>
#include <curl/curl.h>
#include <thread>
#include <unistd.h>
#include <poll.h>
#include <exception>
#include <string>

#if defined(CURLWS_TEXT) && defined(CURLWS_BINARY)
#define ENABLE_WEBSOCKETS
#if LIBCURL_VERSION_NUM >= 0x080200
/* curl 8.2.0 and newer → const version */
#define CURL_WS_META_CONST const
#else
/* curl 8.0.x and 8.1.x → non-const version */
#define CURL_WS_META_CONST
#endif
#endif

static long long ws_now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

typedef struct {
    char* data;
    size_t len;
    size_t cap;
} ws_msg;

void ws_append(ws_msg* m, const void* src, size_t n) {
    if(n == 0) {
        return;
    }
    if(m->len + n > m->cap) {
        size_t newcap = (m->len + n) * 2;
        m->data = (char*)realloc(m->data, newcap);
        m->cap = newcap;
    }
    memcpy(m->data + m->len, src, n);
    m->len += n;
}

// libcurl 8.0.1 does not expose FIN/CURLWS_CONT on the first frame of a
// fragmented text message, so a partial JSON-RPC message can look complete.
// Check structural JSON completeness before dispatching text frames.
static bool ws_json_complete(const ws_msg* m) {
    bool started = false;
    bool inString = false;
    bool escape = false;
    int depth = 0;
    for(size_t i = 0; i < m->len; i++) {
        char c = m->data[i];
        if(!started) {
            if(c == ' ' || c == '\t' || c == '\r' || c == '\n')
                continue;
            if(c != '{' && c != '[')
                return true;
            started = true;
            depth = 1;
            continue;
        }
        if(inString) {
            if(escape)
                escape = false;
            else if(c == '\\')
                escape = true;
            else if(c == '"')
                inString = false;
            continue;
        }
        if(c == '"') {
            inString = true;
        } else if(c == '{' || c == '[') {
            depth++;
        } else if(c == '}' || c == ']') {
            depth--;
            if(depth <= 0)
                return true;
        }
    }
    return false;
}

void poll_socket(curl_socket_t sock, int timeout_ms) {
    if(sock == CURL_SOCKET_BAD) {
        return;
    }
    struct pollfd pfd = {
        .fd = sock,
        .events = POLLIN | POLLERR | POLLHUP};

    poll(&pfd, 1, timeout_ms);
}

// Extract only non-sensitive routing metadata from JSON messages for diagnostics.
// Never log full payloads: they contain TURN credentials, XUIDs and session data.
static std::string summarize_json(const std::string& raw) {
    std::string s;
    s.reserve(raw.size());
    auto hexVal = [](char c) -> int {
        if(c >= '0' && c <= '9') return c - '0';
        if(c >= 'a' && c <= 'f') return c - 'a' + 10;
        if(c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    for(size_t i = 0; i < raw.size(); i++) {
        if(raw[i] != '\\' || i + 1 >= raw.size()) {
            s.push_back(raw[i]);
            continue;
        }
        char c = raw[++i];
        if(c == 'u' && i + 4 < raw.size()) {
            int v = 0;
            bool ok = true;
            for(size_t j = 1; j <= 4; j++) {
                int h = hexVal(raw[i + j]);
                if(h < 0) { ok = false; break; }
                v = (v << 4) | h;
            }
            if(ok) {
                i += 4;
                if(v >= 0x20 && v < 0x7f)
                    s.push_back((char)v);
                else
                    s.push_back('?');
                continue;
            }
        }
        if(c == 'n') s.push_back('\n');
        else if(c == 'r') s.push_back('\r');
        else if(c == 't') s.push_back('\t');
        else s.push_back(c);
    }

    std::string fields;
    auto addField = [&](const std::string& value) {
        if(value.empty() || fields.find(value) != std::string::npos)
            return;
        if(!fields.empty())
            fields += ",";
        fields += value;
    };
    int keyCount = 0;
    for(size_t i = 0; i < s.size() && keyCount < 48; i++) {
        if(s[i] != '"')
            continue;
        size_t keyStart = i + 1;
        size_t p = keyStart;
        while(p < s.size() && s[p] != '"' && s[p] != '\\' && p - keyStart < 64)
            p++;
        if(p >= s.size() || s[p] != '"') {
            i = p;
            continue;
        }
        std::string key = s.substr(keyStart, p - keyStart);
        size_t q = p + 1;
        while(q < s.size() && (s[q] == ' ' || s[q] == '\t' || s[q] == '\r' || s[q] == '\n'))
            q++;
        if(q >= s.size() || s[q] != ':') {
            i = p;
            continue;
        }
        keyCount++;
        addField("k:" + key);
        bool scalarField = key == "method" || key == "type" || key == "messageType" ||
                           key == "signalType" || key == "sdpType" || key == "kind" ||
                           key == "resourceType" || key == "result" || key == "error" ||
                           key == "errorCode" || key == "status" || key == "reason" ||
                           key == "connectionType" || key == "negotiationType";
        size_t v = q + 1;
        while(v < s.size() && (s[v] == ' ' || s[v] == '\t' || s[v] == '\r' || s[v] == '\n'))
            v++;
        if(scalarField && v < s.size() && s[v] == '"') {
            size_t ve = v + 1;
            while(ve < s.size() && s[ve] != '"' && s[ve] != '\\' && ve - v < 64)
                ve++;
            if(ve < s.size() && s[ve] == '"')
                addField(key + "=" + s.substr(v + 1, ve - v - 1));
        } else if(scalarField && v < s.size() && (s[v] == '-' || (s[v] >= '0' && s[v] <= '9'))) {
            size_t ve = v + 1;
            while(ve < s.size() && s[ve] >= '0' && s[ve] <= '9' && ve - v < 16)
                ve++;
            if(ve < s.size() && (s[ve] == ',' || s[ve] == '}' || s[ve] == ' ' || s[ve] == '\n'))
                addField(key + "=" + s.substr(v, ve - v));
        }
        i = q;
    }
    if(fields.empty())
        return "fields=";
    return "fields=" + fields;
}

HttpClientWebSocket::HttpClientWebSocket(FakeJni::JLong owner) {
    HttpClientWebSocket::owner = owner;

#ifdef ENABLE_WEBSOCKETS
    Log::debug("HttpClientWebSocket", "using libcurl %s", LIBCURL_VERSION);
    curl = curl_easy_init();
    curl_easy_setopt(curl, CURLOPT_CONNECT_ONLY, 2L);
#endif

    jvm = (void*)&FakeJni::JniEnvContext().getJniEnv().getVM();
}
HttpClientWebSocket::~HttpClientWebSocket() {
#ifdef ENABLE_WEBSOCKETS
    connected = false;
    curl_slist_free_all(header);
    curl_easy_cleanup(curl);
#endif
}

void HttpClientWebSocket::connect(std::shared_ptr<FakeJni::JString> url, std::shared_ptr<FakeJni::JString> wst) {
    std::string urlStr = url->asStdString();
    std::string wstStr = wst->asStdString();
    Log::debug("HttpClientWebSocket", "connect called, url: %s, wst: %s", urlStr.c_str(), wstStr.c_str());
    std::thread([this, urlStr, wstStr]() {
#ifdef ENABLE_WEBSOCKETS
        char errbuf[CURL_ERROR_SIZE] = {0};
        curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, errbuf);
        curl_easy_setopt(curl, CURLOPT_URL, urlStr.c_str());
        // WebSocket upgrades over HTTP/2 are not supported by libcurl 8.0.x
        curl_easy_setopt(curl, CURLOPT_HTTP_VERSION, (long)CURL_HTTP_VERSION_1_1);
        curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 30L);
        curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
        header = curl_slist_append(header, ("Sec-WebSocket-Protocol: " + wstStr).c_str());
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, header);
        auto ret = curl_easy_perform(curl);
        if(ret == CURLE_OK) {
            Log::debug("HttpClientWebSocket", "websocket connection established");
            sendOpened();

            ws_msg msg = {0};
            int msgType = 0;
            bool msgActive = false;
            pingSentMs.store(0);
            lastInboundMs.store(ws_now_ms());

            while(connected.load()) {
                // The signaling server can leave the TCP connection half-open: sends
                // succeed locally but nothing arrives anymore (no FIN/RST for ~18 min).
                // Detect a missing Pong to System_Ping and force a reconnect via onClose.
                long long pingAt = pingSentMs.load();
                if(pingAt > 0) {
                    long long now = ws_now_ms();
                    if(now - pingAt > 15000 && lastInboundMs.load() < pingAt) {
                        Log::error("HttpClientWebSocket", "ping timeout: no response for %lld ms, closing websocket", now - pingAt);
                        break;
                    }
                }

                char buf[512];
                size_t n = 0;
                CURL_WS_META_CONST struct curl_ws_frame* meta = nullptr;

                curlMu.lock();
                CURLcode rc = curl_ws_recv(curl, buf, sizeof(buf), &n, &meta);
                curl_socket_t sock = CURL_SOCKET_BAD;
                if(rc == CURLE_AGAIN) {
                    curl_easy_getinfo(curl, CURLINFO_ACTIVESOCKET, &sock);
                }
                int flags = meta ? meta->flags : 0;
                curl_off_t bytesleft = meta ? meta->bytesleft : 0;
                curlMu.unlock();

                if(rc == CURLE_AGAIN) {
                    poll_socket(sock, 100);  // sleep until readable
                    continue;
                }

                if(rc != CURLE_OK) {
                    Log::debug("HttpClientWebSocket", "recv loop ended: %d (%s)", (int)rc, curl_easy_strerror(rc));
                    break;
                }

                if(!meta) {
                    continue;
                }
                if(n > 0) {
                    lastInboundMs.store(ws_now_ms());
                } else if(!(flags & CURLWS_CLOSE)) {
                    // libcurl returns CURLE_OK with n=0 and stale metadata when a
                    // frame header is split across reads; do not treat it as a frame.
                    continue;
                }

                if(flags & CURLWS_CLOSE) {
                    Log::debug("HttpClientWebSocket", "received CLOSE frame");
                    break;
                }

                if(flags & CURLWS_PING) {
                    // libcurl replies to complete PING frames automatically in non-raw mode
                    continue;
                }

                if(flags & CURLWS_PONG) {
                    continue;
                }

                int frameType = flags & (CURLWS_TEXT | CURLWS_BINARY);
                if(frameType) {
                    if(msgActive) {
                        // A fresh TEXT/BINARY frame while a partial message is buffered
                        // means the previous message was abandoned; drop it instead of
                        // concatenating unrelated payloads forever.
                        Log::debug("HttpClientWebSocket", "discarding stale partial message (%zu bytes)", msg.len);
                        msg.len = 0;
                    }
                    msgType = frameType;
                    msgActive = true;
                }

                if(!msgActive) {
                    // Ignore continuation payloads that did not start with a text/binary frame
                    continue;
                }

                ws_append(&msg, buf, n);

                if(bytesleft != 0 || (flags & CURLWS_CONT)) {
                    continue;
                }
                if(msgType == CURLWS_TEXT && !ws_json_complete(&msg)) {
                    continue;
                }

                // full message assembled
                if(msgType & CURLWS_TEXT) {
                    std::string cont((const char*)msg.data, msg.len);
                    Log::debug("HttpClientWebSocket", "onMessage text len=%zu %s", cont.size(), summarize_json(cont).c_str());
                    try {
                        FakeJni::LocalFrame frame(*(FakeJni::Jvm*)jvm);
                        auto method = getClass().getMethod("(Ljava/lang/String;)V", "onMessage");
                        if(method) {
                            method->invoke(frame.getJniEnv(), this, frame.getJniEnv().createLocalReference(std::make_shared<FakeJni::JString>(cont)));
                        } else {
                            Log::error("HttpClientWebSocket", "onMessage method not found");
                        }
                    } catch(std::exception const& e) {
                        Log::error("HttpClientWebSocket", "Exception in onMessage: %s", e.what());
                    } catch(...) {
                        Log::error("HttpClientWebSocket", "Unknown exception in onMessage");
                    }
                } else if(msgType & CURLWS_BINARY) {
                    Log::debug("HttpClientWebSocket", "onBinaryMessage len=%zu", msg.len);
                    try {
                        FakeJni::LocalFrame frame(*(FakeJni::Jvm*)jvm);
                        auto method = getClass().getMethod("(Ljava/nio/ByteBuffer;)V", "onBinaryMessage");
                        if(method) {
                            method->invoke(frame.getJniEnv(), this, frame.getJniEnv().createLocalReference(std::make_shared<jnivm::ByteBuffer>(msg.data, msg.len)));
                        } else {
                            Log::error("HttpClientWebSocket", "onBinaryMessage method not found");
                        }
                    } catch(std::exception const& e) {
                        Log::error("HttpClientWebSocket", "Exception in onBinaryMessage: %s", e.what());
                    } catch(...) {
                        Log::error("HttpClientWebSocket", "Unknown exception in onBinaryMessage");
                    }
                }
                msg.len = 0;  // reuse buffer
                msgType = 0;
                msgActive = false;
            }

            if(msg.data) {
                free(msg.data);
                msg.data = nullptr;
                msg.len = 0;
                msg.cap = 0;
            }
            sendClosed();
        } else {
            Log::error("HTTPClientWebSocket", "websocket connection failed: %d (%s) %s", (int)ret, curl_easy_strerror(ret), errbuf);
            connected = false;
            try {
                FakeJni::LocalFrame frame(*(FakeJni::Jvm*)jvm);
                auto method = getClass().getMethod("()V", "onFailure");
                if(method) {
                    method->invoke(frame.getJniEnv(), this);
                } else {
                    Log::error("HttpClientWebSocket", "onFailure method not found");
                }
            } catch(std::exception const& e) {
                Log::error("HttpClientWebSocket", "Exception in onFailure: %s", e.what());
            } catch(...) {
                Log::error("HttpClientWebSocket", "Unknown exception in onFailure");
            }
        }
#else
        Log::error("HTTPClientWebSocket", "Missing curl websocket support");
        sendOpened();
#endif
    }).detach();
}

void HttpClientWebSocket::addHeader(std::shared_ptr<FakeJni::JString> name, std::shared_ptr<FakeJni::JString> value) {
    std::string nameStr = name->asStdString();
    Log::debug("HttpClientWebSocket", "addHeader called, name: %s", nameStr.c_str());
    header = curl_slist_append(header, (nameStr + ": " + value->asStdString()).c_str());
}

FakeJni::JBoolean HttpClientWebSocket::sendMessage(std::shared_ptr<FakeJni::JString> msg) {
    std::string data = msg->asStdString();
    if(!connected.load()) {
        Log::debug("HttpClientWebSocket", "sendMessage ignored (not connected), len=%zu", data.size());
        return false;
    }
#ifdef ENABLE_WEBSOCKETS
    size_t sent = 0;
    curlMu.lock();
    CURLcode rc = curl_ws_send(curl, data.data(), data.size(), &sent, 0, CURLWS_TEXT);
    curlMu.unlock();
    if(rc != CURLE_OK || sent != data.size()) {
        Log::error("HttpClientWebSocket", "sendMessage failed: rc=%d (%s) sent=%zu len=%zu", (int)rc, curl_easy_strerror(rc), sent, data.size());
        return false;
    }
    if(data.find("System_Ping_v1_0") != std::string::npos) {
        pingSentMs.store(ws_now_ms());
    }
    Log::debug("HttpClientWebSocket", "sendMessage sent len=%zu %s", sent, summarize_json(data).c_str());
#else
    (void)data;
#endif
    return true;
}

FakeJni::JBoolean HttpClientWebSocket::sendBinaryMessage(std::shared_ptr<jnivm::ByteBuffer> msg) {
    if(!connected.load()) {
        Log::debug("HttpClientWebSocket", "sendBinaryMessage ignored (not connected), len=%zu", (size_t)msg->capacity);
        return false;
    }
#ifdef ENABLE_WEBSOCKETS
    size_t sent = 0;
    curlMu.lock();
    CURLcode rc = curl_ws_send(curl, msg->buffer, msg->capacity, &sent, 0, CURLWS_BINARY);
    curlMu.unlock();
    if(rc != CURLE_OK || sent != (size_t)msg->capacity) {
        Log::error("HttpClientWebSocket", "sendBinaryMessage failed: rc=%d (%s) sent=%zu len=%zu", (int)rc, curl_easy_strerror(rc), sent, (size_t)msg->capacity);
        return false;
    }
    Log::debug("HttpClientWebSocket", "sendBinaryMessage sent len=%zu", sent);
#endif
    return true;
}

void HttpClientWebSocket::disconnect(int id) {
    Log::debug("HttpClientWebSocket", "disconnect called, id: %d", id);
#ifdef ENABLE_WEBSOCKETS
    connected = false;
    size_t sent = 0;
    curlMu.lock();
    curl_ws_send(curl, "", 0, &sent, 0, CURLWS_CLOSE);
    curlMu.unlock();
#else
    (void)id;
#endif
}

void HttpClientWebSocket::sendOpened() {
    bool expected = false;
    // Mark connected before invoking onOpen: the callback may synchronously
    // send the initial JSON-RPC handshake from inside onOpen().
    if(connected.compare_exchange_strong(expected, true)) {
        Log::debug("HttpClientWebSocket", "Sending onOpen");
        try {
            FakeJni::LocalFrame frame(*(FakeJni::Jvm*)jvm);
            auto method = getClass().getMethod("()V", "onOpen");
            if(method) {
                method->invoke(frame.getJniEnv(), this);
            } else {
                Log::error("HttpClientWebSocket", "onOpen method not found");
            }
        } catch(std::exception const& e) {
            Log::error("HttpClientWebSocket", "Exception in onOpen: %s", e.what());
        } catch(...) {
            Log::error("HttpClientWebSocket", "Unknown exception in onOpen");
        }
    }
}

void HttpClientWebSocket::sendClosed() {
    Log::debug("HttpClientWebSocket", "Sending onClose");
    connected = false;
    try {
        FakeJni::LocalFrame frame(*(FakeJni::Jvm*)jvm);
        auto method = getClass().getMethod("(I)V", "onClose");
        if(method) {
            method->invoke(frame.getJniEnv(), this, 0);
        } else {
            Log::error("HttpClientWebSocket", "onClose method not found");
        }
    } catch(std::exception const& e) {
        Log::error("HttpClientWebSocket", "Exception in onClose: %s", e.what());
    } catch(...) {
        Log::error("HttpClientWebSocket", "Unknown exception in onClose");
    }
}
