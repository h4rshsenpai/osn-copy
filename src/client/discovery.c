#define _DEFAULT_SOURCE // getifaddrs under -std=c23
#include "discovery.h"
#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <errno.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <stdio.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

constexpr int DISCOVERY_ATTEMPTS = 3;
constexpr int DISCOVERY_TIMEOUT_SEC = 2;

// one broadcast, then wait up to DISCOVERY_TIMEOUT_SEC for a valid reply
static bool discovery_attempt(int sock, const struct sockaddr_in *dest, in_addr_t *addr, in_port_t *port) {
  uint8_t buf[64];
  size_t off = 0;
  put_u8(buf, &off, DISCOVERY_REQUEST);
  put_u8(buf, &off, DISCOVERY_ID);
  
  // 255.255.255.255, plus every interface's own broadcast address (macOS
  // often refuses the former without a default route)
  bool sent = sendto(sock, buf, off, 0, (const struct sockaddr *)dest, sizeof *dest) != -1;
  struct ifaddrs *ifs;
  if (getifaddrs(&ifs) == 0) {
    for (struct ifaddrs *ifa = ifs; ifa; ifa = ifa->ifa_next) {
      if (!ifa->ifa_addr || ifa->ifa_addr->sa_family != AF_INET || !(ifa->ifa_flags & IFF_BROADCAST) || !(ifa->ifa_flags & IFF_UP) || !ifa->ifa_broadaddr) {
        continue;
      }
      struct sockaddr_in bcast = *dest;
      bcast.sin_addr = ((struct sockaddr_in *)ifa->ifa_broadaddr)->sin_addr;
      sent |= sendto(sock, buf, off, 0, (struct sockaddr *)&bcast, sizeof bcast) != -1;
    }
    freeifaddrs(ifs);
  }
  if (!sent) {
    perror("discovery sendto");
    return false;
  }

  // SO_RCVTIMEO restarts on every recvfrom
  uint64_t deadline = monotonic_ms() + DISCOVERY_TIMEOUT_SEC * 1000;
  while (monotonic_ms() < deadline) {
    
    struct sockaddr_in sched_address = {};
    socklen_t address_len = sizeof sched_address;
    ssize_t n = recvfrom(sock, buf, sizeof buf, 0, (struct sockaddr *)&sched_address, &address_len);
    if (n == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        return false; // timed out
      }
      if (errno == EINTR) {
        continue;
      }
      perror("discovery recvfrom");
      return false;
    }

    off = 0;
    if ((size_t)n < DISCOVERY_RESPONSE_LEN || get_u8(buf, &off) != DISCOVERY_RESPONSE || get_u8(buf, &off) != DISCOVERY_ID) {
      printf("bad discovery ack\n");
      continue;
    }
    in_port_t scheduler_port = htons(get_u16(buf, &off));

    printf("[Client] Scheduler found at %s:%d.\n", inet_ntoa(sched_address.sin_addr), ntohs(scheduler_port));

    *addr = sched_address.sin_addr.s_addr;
    *port = scheduler_port;
    return true;
  }
  return false;
}

bool discovery_find(in_port_t disc_port, in_addr_t *addr, in_port_t *port) {
  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock == -1) {
    perror("discovery socket");
    return false;
  }
  int on = 1;
  setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &on, sizeof on);
  struct timeval timeout = {.tv_sec = DISCOVERY_TIMEOUT_SEC};
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);

  printf("[Client] Looking for scheduler via UDP discovery (port %d)...\n", ntohs(disc_port));

  struct sockaddr_in dest = {};
  dest.sin_family = AF_INET;
  dest.sin_port = disc_port;
  dest.sin_addr.s_addr = htonl(INADDR_BROADCAST);

  for (int attempt = 1; attempt <= DISCOVERY_ATTEMPTS; attempt++) {
    if (discovery_attempt(sock, &dest, addr, port)) {
      close(sock);
      return true;
    }
    printf("[Client] No discovery reply (attempt %d/%d).\n", attempt, DISCOVERY_ATTEMPTS);
  }
  close(sock);
  return false;
}
