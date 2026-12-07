/*
 * Copyright (c) 2026 Germán Méndez Bravo (Kronuz)
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

// reactor::tls::Stream over loopback TCP, a client stream against a server stream: a stream needs
// an open socket, so a client builds it after connecting; bytes cross both ways; and pending() on
// an idle client connection answers what a reuse check needs: false while nothing waits, true for a
// record read ahead behind the one taken, the peer's FIN, its reset, its close_notify, or new bytes.
// `reactor_tls_stream_test [name]` runs one part; none runs all. A failed check prints "FAIL <what>".
#include "reactor_tls_stream.h"

#include <asio/io_context.hpp>
#include <asio/write.hpp>

#include <openssl/evp.h>
#include <openssl/x509v3.h>

#include <chrono>
#include <cstdio>
#include <cstring>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

static int failures = 0;
static void check(bool ok, const char* what) {
	std::printf("%s %s\n", ok ? "ok" : "FAIL", what);
	if (!ok) { ++failures; }
}

// A server context presenting a fresh self-signed certificate for localhost, and a client context
// that trusts it and verifies the peer.
struct Contexts {
	asio::ssl::context server{asio::ssl::context::tls}, client{asio::ssl::context::tls};
	Contexts() {
		EVP_PKEY* key = EVP_EC_gen("P-256");
		X509* x = X509_new();
		X509_set_version(x, 2);
		ASN1_INTEGER_set(X509_get_serialNumber(x), 1);
		X509_gmtime_adj(X509_getm_notBefore(x), 0);
		X509_gmtime_adj(X509_getm_notAfter(x), 3600);
		X509_set_pubkey(x, key);
		X509_NAME* name = X509_NAME_new();
		X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0);
		X509_set_subject_name(x, name);
		X509_set_issuer_name(x, name);
		X509_NAME_free(name);
		X509V3_CTX v3;
		X509V3_set_ctx_nodb(&v3);
		X509V3_set_ctx(&v3, x, x, nullptr, nullptr, 0);
		X509_EXTENSION* san = X509V3_EXT_conf(nullptr, &v3, "subjectAltName", "DNS:localhost,IP:127.0.0.1");
		X509_add_ext(x, san, -1);
		X509_EXTENSION_free(san);
		X509_sign(x, key, EVP_sha256());
		SSL_CTX_use_certificate(server.native_handle(), x);
		SSL_CTX_use_PrivateKey(server.native_handle(), key);
		SSL_CTX_set_num_tickets(server.native_handle(), 0);   // as server_context: no ticket follows the handshake
		X509_STORE_add_cert(SSL_CTX_get_cert_store(client.native_handle()), x);
		client.set_verify_mode(asio::ssl::verify_peer);
		X509_free(x);
		EVP_PKEY_free(key);
	}
};

// Runs the loop until `done` holds.
static void run_until(asio::io_context& io, const std::function<bool()>& done) {
	io.restart();
	while (!done()) { io.run_one(); }
}

// A handshaken pair over loopback: the client's stream is built after its socket connects.
struct Pair {
	asio::io_context io;
	std::optional<reactor::tls::Stream> server, client;
	explicit Pair(Contexts& contexts) {
		asio::ip::tcp::acceptor acceptor(io, {asio::ip::address_v4::loopback(), 0});
		asio::ip::tcp::socket socket(io);
		socket.connect(acceptor.local_endpoint());
		server.emplace(acceptor.accept(), contexts.server);
		client.emplace(std::move(socket), contexts.client);
		reactor::tls::bind_hostname(client->native_handle(), "localhost");
		std::optional<asio::error_code> s, c;
		server->async_handshake(asio::ssl::stream_base::server, [&](asio::error_code e) { s = e; });
		client->async_handshake(asio::ssl::stream_base::client, [&](asio::error_code e) { c = e; });
		run_until(io, [&] { return s && c; });
		if (*s || *c || SSL_get_verify_result(client->native_handle()) != X509_V_OK) { throw std::runtime_error("handshake"); }
	}
	asio::error_code write(reactor::tls::Stream& stream, const std::string& bytes) {
		std::optional<asio::error_code> r;
		asio::async_write(stream, asio::buffer(bytes), [&](asio::error_code e, std::size_t) { r = e; });
		run_until(io, [&] { return r.has_value(); });
		return *r;
	}
	std::string read(reactor::tls::Stream& stream) {
		char buffer[4096];
		std::optional<asio::error_code> r;
		std::size_t n = 0;
		stream.async_read_some(asio::buffer(buffer), [&](asio::error_code e, std::size_t m) { r = e, n = m; });
		run_until(io, [&] { return r.has_value(); });
		return std::string(buffer, n);
	}
	// What the client's idle connection answers once the peer's last act has had time to land.
	bool pending_after_a_moment() {
		std::this_thread::sleep_for(std::chrono::milliseconds(50));
		return client->pending();
	}
};

static void unopened() {
	Contexts contexts;
	asio::io_context io;
	bool threw = false;
	try {
		reactor::tls::Stream stream(asio::ip::tcp::socket(io), contexts.client);
	} catch (const std::exception&) {
		threw = true;
	}
	check(threw, "unopened: a stream on an unopened socket throws, so a client builds it after connect");
}

static void exchange() {
	Contexts contexts;
	Pair pair(contexts);
	check(!pair.client->pending(), "exchange: a fresh connection has nothing pending");
	check(!pair.write(*pair.client, "ping") && pair.read(*pair.server) == "ping", "exchange: the client's bytes reach the server");
	check(!pair.write(*pair.server, "pong") && pair.read(*pair.client) == "pong", "exchange: the server's bytes reach the client");
	check(!pair.pending_after_a_moment(), "exchange: nothing pending once the answer is read");
}

// Two records in one flight: the client's read takes the first; read-ahead keeps the second in
// OpenSSL, unprocessed, where SSL_pending does not see it.
static void read_ahead() {
	Contexts contexts;
	Pair pair(contexts);
	check(!pair.write(*pair.server, "RESPONSE") && !pair.write(*pair.server, "EXTRA"), "read_ahead: the server writes two records");
	std::this_thread::sleep_for(std::chrono::milliseconds(50));
	check(pair.read(*pair.client) == "RESPONSE", "read_ahead: the client reads the first record");
	check(SSL_pending(pair.client->native_handle()) == 0, "read_ahead: SSL_pending sees nothing of the second");
	check(pair.client->pending(), "read_ahead: pending() sees the record read ahead");
	check(pair.read(*pair.client) == "EXTRA" && !pair.pending_after_a_moment(), "read_ahead: once it is read, nothing is pending");
}

// The peer closes an idle connection without close_notify: FIN, and no byte to read.
static void peer_fin() {
	Contexts contexts;
	Pair pair(contexts);
	asio::error_code ignored;
	pair.server->lowest_layer().shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
	pair.server->lowest_layer().close(ignored);
	check(pair.client->lowest_layer().available() == 0, "peer_fin: the socket has no byte available");
	check(pair.pending_after_a_moment(), "peer_fin: pending() sees the FIN");
}

static void peer_reset() {
	Contexts contexts;
	Pair pair(contexts);
	asio::error_code ignored;
	pair.server->lowest_layer().set_option(asio::socket_base::linger(true, 0), ignored);
	pair.server->lowest_layer().close(ignored);
	check(pair.pending_after_a_moment(), "peer_reset: pending() sees the reset");
}

static void close_notify() {
	Contexts contexts;
	Pair pair(contexts);
	check(SSL_shutdown(pair.server->native_handle()) >= 0, "close_notify: the server sends close_notify");
	check(pair.pending_after_a_moment(), "close_notify: pending() sees it");
}

static void late_bytes() {
	Contexts contexts;
	Pair pair(contexts);
	check(!pair.pending_after_a_moment(), "late_bytes: idle with nothing pending");
	check(!pair.write(*pair.server, "late"), "late_bytes: the server writes after the client went idle");
	check(pair.pending_after_a_moment(), "late_bytes: pending() sees them");
}

int main(int argc, char** argv) {
	const std::pair<const char*, void (*)()> parts[] = {{"unopened", unopened}, {"exchange", exchange}, {"read_ahead", read_ahead},
		{"peer_fin", peer_fin}, {"peer_reset", peer_reset}, {"close_notify", close_notify}, {"late_bytes", late_bytes}};
	for (const auto& [name, part] : parts) {
		if (argc < 2 || std::strcmp(argv[1], name) == 0) { part(); }
	}
	std::printf("%s\n", failures ? "FAILED" : "PASSED");
	return failures ? 1 : 0;
}
