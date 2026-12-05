// strict -std=c23 hides SO_REUSEPORT on glibc; macOS exposes it by default
#if defined(__linux__) && !defined(_DEFAULT_SOURCE)
#define _DEFAULT_SOURCE
#endif
#include "discovery.h"
#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

int discovery_listen(in_port_t port) {
  int sock = socket(PF_INET, SOCK_DGRAM, 0);
  if (sock == -1) {
    die("[SCHEDULER] failed to create discovery socket");
  }
  // allow rebinding the port right after a restart
  int on = 1;
  if (setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on) != 0) {
    die("[SCHEDULER] failed to set SO_REUSEADDR on discovery socket");
  }
  if (setsockopt(sock, SOL_SOCKET, SO_REUSEPORT, &on, sizeof on) != 0) {
    die("[SCHEDULER] failed to set SO_REUSEPORT on discovery socket");
  }

  struct sockaddr_in sa = {0};
  sa.sin_family = AF_INET;
  sa.sin_port = port;
  sa.sin_addr.s_addr = htonl(INADDR_ANY);
  if (bind(sock, (struct sockaddr *)&sa, sizeof sa) != 0) {
    die("[SCHEDULER] failed to bind discovery socket");
  }
  return sock;
}

void discovery_respond(int sock, in_port_t tcp_port) {
  uint8_t buf[64];
  struct sockaddr_in addr = {};
  socklen_t address_len = sizeof addr;
  ssize_t n = recvfrom(sock, buf, sizeof buf, 0, (struct sockaddr *)&addr, &address_len);

  if (n == -1) {
    perror("discovery recvfrom");
    return;
  }

  size_t off = 0;
  if ((size_t)n < DISCOVERY_REQUEST_LEN || get_u8(buf, &off) != DISCOVERY_REQUEST) {
    return; // not a discovery request, ignore it
  }
  uint8_t id = get_u8(buf, &off);

  off = 0;
  put_u8(buf, &off, DISCOVERY_RESPONSE);
  put_u8(buf, &off, id);
  put_u16(buf, &off, ntohs(tcp_port));
  sendto(sock, buf, off, 0, (struct sockaddr *)&addr, sizeof addr);
  sched_log("[SCHEDULER] Discovery request from %s, replied with TCP port %d", inet_ntoa(addr.sin_addr), ntohs(tcp_port));
}

