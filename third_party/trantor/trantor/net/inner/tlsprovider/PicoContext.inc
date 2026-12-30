// Shared only by static-certificate server connections. Keep the OpenSSL
// context as the single source of truth for key and chain loading.
struct PicoContext : ptls_on_client_hello_t {
    // Each listener owns its own ticket key. Never accept early data or
    // share a resumption identity across certificate contexts.
    struct Tickets : ptls_encrypt_ticket_t {
        unsigned char key[32]{};
        ~Tickets() { OPENSSL_cleanse(key, sizeof(key)); }

        static int process(ptls_encrypt_ticket_t *self, ptls_t *, int encrypt,
                           ptls_buffer_t *dst, ptls_iovec_t src) {
            auto &algo = ptls_openssl_aes256gcm;
            unsigned char iv[12];
            if (algo.iv_size != sizeof(iv)) return PTLS_ERROR_LIBRARY;
            const auto overhead = sizeof(iv) + algo.tag_size;
            if (!encrypt && src.len < overhead) return PTLS_ERROR_LIBRARY;
            if (ptls_buffer_reserve(dst, src.len + overhead)) return PTLS_ERROR_NO_MEMORY;
            auto *output = dst->base + dst->off;
            if (encrypt) {
                ptls_openssl_random_bytes(iv, sizeof(iv));
                memcpy(output, iv, sizeof(iv));
            } else {
                memcpy(iv, src.base, sizeof(iv));
            }
            auto *aead = ptls_aead_new_direct(&algo, encrypt, static_cast<Tickets*>(self)->key, iv);
            if (!aead) return PTLS_ERROR_LIBRARY;
            if (encrypt) {
                dst->off += sizeof(iv) + ptls_aead_encrypt(aead, output + sizeof(iv),
                                                           src.base, src.len, 0, nullptr, 0);
            } else {
                auto n = ptls_aead_decrypt(aead, output, src.base + sizeof(iv),
                                           src.len - sizeof(iv), 0, nullptr, 0);
                if (n != src.len - overhead) {
                    OPENSSL_cleanse(output, src.len);
                    ptls_aead_free(aead);
                    return PTLS_ERROR_LIBRARY;
                }
                dst->off += n;
            }
            ptls_aead_free(aead);
            return 0;
        }
    } tickets;
    ptls_context_t ctx{};
    ptls_openssl_sign_certificate_t signer{};
    std::vector<std::string> protocols;

    ~PicoContext() {
        if (signer.key) ptls_openssl_dispose_sign_certificate(&signer);
        for (size_t i = 0; i < ctx.certificates.count; ++i)
            free(ctx.certificates.list[i].base);
        free(ctx.certificates.list);
    }

    bool init(SSL_CTX *ssl, const std::vector<std::string> &alpn, bool enableTickets) {
        auto *key = SSL_CTX_get0_privatekey(ssl);
        auto *cert = SSL_CTX_get0_certificate(ssl);
        STACK_OF(X509) *chain = nullptr;
        SSL_CTX_get0_chain_certs(ssl, &chain);
        if (!cert || !key || ptls_openssl_init_sign_certificate(&signer, key) ||
            ptls_openssl_load_certificates(&ctx, cert, chain)) return false;
        protocols = alpn;
        ctx.random_bytes = ptls_openssl_random_bytes;
        ctx.get_time = &ptls_get_time;
        ctx.key_exchanges = ptls_openssl_key_exchanges_all;
        ctx.cipher_suites = ptls_openssl_cipher_suites;
        ctx.sign_certificate = &signer.super;
        ctx.max_buffer_size = 128 * 1024;
        if (enableTickets) {
            ptls_openssl_random_bytes(tickets.key, sizeof(tickets.key));
            tickets.cb = Tickets::process;
            ctx.encrypt_ticket = &tickets;
            ctx.ticket_lifetime = 7200;
            ctx.require_dhe_on_psk = 1;
        }
        ctx.on_client_hello = this;
        cb = [](ptls_on_client_hello_t *self, ptls_t *tls,
                ptls_on_client_hello_parameters_t *hello) -> int {
            auto name = hello->server_name;
            if (name.len) {
                if (memchr(name.base, 0, name.len)) return PTLS_ALERT_ILLEGAL_PARAMETER;
                int err = ptls_set_server_name(tls, reinterpret_cast<char*>(name.base), name.len);
                if (err) return err;
            }
            auto offered = hello->negotiated_protocols;
            for (auto &p : static_cast<PicoContext*>(self)->protocols)
                for (size_t i = 0; i < offered.count; ++i)
                    if (p.size() == offered.list[i].len &&
                        !memcmp(p.data(), offered.list[i].base, p.size()))
                        return ptls_set_negotiated_protocol(tls, p.data(), p.size());
            return 0;
        };
        return true;
    }
};
