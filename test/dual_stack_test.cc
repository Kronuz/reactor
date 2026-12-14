// dual_stack_test -- a TcpServer bound to "::" accepts 127.0.0.1 and ::1 clients on both accept
// paths, even when the OS defaults IPV6_V6ONLY on (FreeBSD): the hook forces it on after open.

#include <cstdio>
#include <string>

#define REACTOR_TEST_AFTER_OPEN(acceptor) (acceptor).set_option(asio::ip::v6_only(true))
#include "session_helpers.h"
#include "udp_helpers.h"

static int connect_v6(unsigned short port) {
	int fd = ::socket(AF_INET6, SOCK_STREAM, 0);
	sockaddr_in6 a{}; a.sin6_family = AF_INET6; a.sin6_port = htons(port); a.sin6_addr = in6addr_loopback;
	timeval tv{.tv_sec = 5, .tv_usec = 0};
	::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
	if (::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof(a)) != 0) { ::close(fd); return -1; }
	return fd;
}

static bool has_ipv6_loopback() {
	int fd = ::socket(AF_INET6, SOCK_STREAM, 0);
	if (fd < 0) { return false; }
	sockaddr_in6 a{}; a.sin6_family = AF_INET6; a.sin6_addr = in6addr_loopback;
	const bool ok = ::bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof(a)) == 0;
	::close(fd);
	return ok;
}

static void run(bool reuse_port, const char* name) {
	reactor::TcpServer server(reuse_port ? 1 : 2, 0, [](asio::ip::tcp::socket socket, reactor::Reactor&, reactor::SessionContext) -> task::task<void> {
		co_await test::write_all(socket, asio::buffer("hi", 2));
	});
	reactor::BindOptions bind;
	bind.address = "::";
	bind.reuse_port = reuse_port;
	server.set_bind_options(bind);
	server.start(0);
	const unsigned short port = server.port();
	int v4 = test::connect_port(port);
	check(v4 >= 0 && test::read_all(v4) == "hi", std::string(name) + ": 127.0.0.1 client is served");
	if (v4 >= 0) { ::close(v4); }
	int v6 = connect_v6(port);
	check(v6 >= 0 && test::read_all(v6) == "hi", std::string(name) + ": ::1 client is served");
	if (v6 >= 0) { ::close(v6); }
	server.stop();
}

int main() {
	std::printf("== reactor dual stack test ==\n");
	if (!has_ipv6_loopback()) { std::printf("SKIP: no ::1 on this host\n"); return 0; }
	run(true, "reuse_port");
	run(false, "shared");
	return g_fail == 0 ? 0 : 1;
}
