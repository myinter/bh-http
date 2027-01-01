    std::unique_ptr<ptls_t, decltype(&ptls_free)> pico_{nullptr, ptls_free};
    size_t helloConsumed_ = 0;
    bool picoReady_ = false, picoClosed_ = false;

    // picotls can grow its output independently (large certificate chains,
    // future algorithms). Only dispose storage it allocated itself. Borrowed
    // plaintext becomes owned by MsgBuffer before dispatch.
    struct PicoBuffer : ptls_buffer_t {
        explicit PicoBuffer(MsgBuffer &target) {
            ptls_buffer_init(this, target.beginWrite(), target.writableBytes());
        }
        PicoBuffer(const PicoBuffer &) = delete;
        ~PicoBuffer() {
            if (is_allocated) ptls_buffer_dispose(this);
        }
    };

    static MsgBuffer &picoOutput() {
        // One reusable global-pool block per I/O thread, not per connection.
        // No message/handshake callback may run with a live borrow.
        static thread_local MsgBuffer scratch(bufferSize, MsgBuffer::LazyInit{});
        if (scratch.writableBytes() < 16384 + 256) scratch.ensureWritableBytes(16384 + 256);
        return scratch;
    }

    bool emitPico(MsgBuffer &scratch, const PicoBuffer &out) {
        if (!out.off) return true;
        auto data = reinterpret_cast<const char*>(out.base);
        if (writeBuffer_.readableBytes()) {
            appendToWriteBuffer(data, out.off);
            return true;
        }
        const auto n = writeCallback_(conn_, data, out.off);
        if (n < 0) return false;
        if (size_t(n) < out.off) {
            if (out.is_allocated) {
                appendToWriteBuffer(data+n, out.off-n);
            } else {
                // Short write: transfer the entire block and advance its head.
                // The next send cannot overwrite another connection's tail.
                scratch.hasWritten(out.off);
                if (n) scratch.retrieve(n);
                writeBuffer_.swap(scratch);
            }
        }
        return true;
    }

    ssize_t sendPico(const char *data, size_t len) {
        if (!picoReady_ || picoClosed_ || processedSslError_) return -1;
        if (writeBuffer_.readableBytes()) return 0;
        size_t done = 0;
        auto &scratch = picoOutput();
        if (len > 16384 && scratch.writableBytes() < 64 * 1024 + 4 * 256)
            scratch.ensureWritableBytes(64 * 1024 + 4 * 256);
        while (done < len && !writeBuffer_.readableBytes()) {
            PicoBuffer out(scratch);
            size_t batch = 0;
            while (done < len && batch < 4) {
                size_t n = std::min<size_t>(len - done, 16384);
                BH_TRAFFIC_ADD(encryptCalls, 1);
                if (ptls_send(pico_.get(), &out, data + done, n)) return -1;
                done += n;
                ++batch;
                if (out.is_allocated) break;
                if (out.capacity - out.off < 16384 + 256) break;
            }
#ifdef BH_HTTP_WS_DIAGNOSTICS
            for (size_t pos = 0; pos + 5 <= out.off;) {
                const auto *wire = static_cast<const unsigned char*>(out.base) + pos;
                const size_t rec = (size_t(wire[3]) << 8) | wire[4];
                if (wire[0] == 23) BH_TRAFFIC_ADD(tlsRecords, 1);
                pos += 5 + rec;
            }
#endif
            if (!emitPico(scratch, out)) return -1;
        }
        return static_cast<ssize_t>(done);
    }

    void recvPico(MsgBuffer *buffer) {
        if (processedSslError_ || picoClosed_) { buffer->retrieveAll(); return; }
        // Bound both record count and wire bytes, including control records.
        size_t records = 0, wireBytes = 0;
        auto fail = [&] {
            processedSslError_ = true;
            errorCallback_(conn_, picoReady_ ? SSLError::kSSLProtocolError : SSLError::kSSLHandshakeError);
        };
        while (buffer->readableBytes() > helloConsumed_) {
            if (records >= 32 || wireBytes >= 64 * 1024) {
                scheduleReadContinuation();
                return;
            }
            size_t n = buffer->readableBytes() - helloConsumed_;
            if (!picoReady_) {
                auto &scratch = picoOutput();
                PicoBuffer out(scratch);
                // Until our first flight keep the original bytes for TLS 1.2
                // fallback, including a ClientHello split across TCP reads.
                int ret = ptls_handshake(pico_.get(), &out, buffer->peek()+helloConsumed_, &n, nullptr);
                if (ret == PTLS_ALERT_PROTOCOL_VERSION && !picoCommitted_) {
                    pico_.reset();
                    initialFd = -1; // replay already-read bytes through Memory BIO
                    started_ = false;
                    startEncryption();
                    if (!processedSslError_) recvData(buffer);
                    return;
                }
                if (!n || (ret && ret != PTLS_ERROR_IN_PROGRESS)) return fail();
                ++records;
                wireBytes += n;
                helloConsumed_ += n;
                if (out.off || !ret) picoCommitted_ = true;
                if (picoCommitted_) {
                    buffer->retrieve(helloConsumed_);
                    helloConsumed_ = 0;
                } else if (helloConsumed_ > 131072) return fail();
                if (!emitPico(scratch, out)) return fail();
                if (ret) continue;
                picoReady_ = true;
                if (auto *p = ptls_get_negotiated_protocol(pico_.get())) setApplicationProtocol(p);
                if (auto *s = ptls_get_server_name(pico_.get())) setSniName(s);
                auto *cert = SSL_CTX_get0_certificate(contextPtr_->ctx());
                if (cert && X509_up_ref(cert)) setLocalCertificate(make_segmented_shared<OpenSSLCertificate>(cert));
                if (handshakeCallback_) handshakeCallback_(conn_);
            } else {
                // Feed exactly one complete record. A split header or body
                // stays in the pooled TCP input, avoiding picotls reassembly.
                // ptls_receive reserves the complete wire size (header included).
                if (n < 5) return;
                const auto *wire = reinterpret_cast<const unsigned char*>(buffer->peek());
                const size_t record = 5 + (size_t(wire[3]) << 8) + wire[4];
                if (record > 5 + 16384 + 256) return fail();
                if (n < record) return;
                n = record;
                constexpr size_t bulk = 16384 - MsgBuffer::kBufferOffset;
                size_t need = record;
                const size_t live = recvBuffer_.readableBytes();
                if (record > 8192 && record <= bulk && live <= bulk - record &&
                    recvBuffer_.writableBytes() < record)
                    need = bulk - live;
                if (recvBuffer_.writableBytes() < need) recvBuffer_.ensureWritableBytes(need);
                PicoBuffer out(recvBuffer_);
                int ret = ptls_receive(pico_.get(), &out, buffer->peek(), &n);
                buffer->retrieve(n);
                ++records;
                wireBytes += n;
                if (ret == PTLS_ALERT_TO_PEER_ERROR(PTLS_ALERT_CLOSE_NOTIFY)) {
                    if (closeCallback_) closeCallback_(conn_);
                    return;
                }
                if (ret || !n) return fail();
                if (out.off) {
                    if (out.is_allocated)
                        recvBuffer_.append(reinterpret_cast<const char*>(out.base), out.off);
                    else
                        recvBuffer_.hasWritten(out.off);
                    if (messageCallback_) messageCallback_(conn_, &recvBuffer_);
                }
            }
            if (processedSslError_ || picoClosed_ || conn_->disconnected()) return;
        }
    }
    bool picoCommitted_ = false;
